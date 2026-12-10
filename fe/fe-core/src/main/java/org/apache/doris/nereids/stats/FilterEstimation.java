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

package org.apache.doris.nereids.stats;

import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.DateLiteralUtils;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.TimeStampNsLiteral;
import org.apache.doris.nereids.stats.FilterEstimation.EstimationContext;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.EqualPredicate;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.LessThanEqual;
import org.apache.doris.nereids.trees.expressions.Like;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.Function;
import org.apache.doris.nereids.trees.expressions.literal.ComparableLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.MaxLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.coercion.RangeScalable;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.model.StatisticRange;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.statistics.model.StatisticsBuilder;

import com.google.common.base.Preconditions;
import com.google.common.collect.BoundType;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import org.apache.commons.math3.util.Precision;
import org.jetbrains.annotations.NotNull;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Calculate selectivity of expression that produces boolean value.
 * TODO: Should consider the distribution of data.
 */
public class FilterEstimation extends ExpressionVisitor<Statistics, EstimationContext> {
    public static final double DEFAULT_INEQUALITY_COEFFICIENT = 0.5;
    // "Range selectivity is prone to producing outliers, so we add this threshold limit.
    // The threshold estimation is calculated based on selecting one month out of fifty years."
    public static final double RANGE_SELECTIVITY_THRESHOLD = 0.0016;
    public static final double DEFAULT_IN_COEFFICIENT = 1.0 / 3.0;

    public static final double DEFAULT_LIKE_COMPARISON_SELECTIVITY = 0.2;
    public static final double DEFAULT_ISNULL_SELECTIVITY = 0.005;

    // Each conditioned OR overlap doubles the visits to its later branch. Track this multiplier
    // on actual filter-estimation paths, rather than using the depth of the expression tree.
    private static final int MAX_OR_EVALUATION_MULTIPLIER = 8;

    public FilterEstimation() {
    }

    /**
     * This method will update the stats according to the selectivity.
     */
    public Statistics estimate(Expression expression, Statistics inputStats) {
        Statistics outputStats = expression.accept(this, new EstimationContext(inputStats));
        if (outputStats.getRowCount() == 0 && inputStats.getDeltaRowCount() > 0) {
            StatisticsBuilder deltaStats = new StatisticsBuilder();
            deltaStats.setDeltaRowCount(0);
            deltaStats.setRowCount(inputStats.getDeltaRowCount());
            for (Expression expr : inputStats.columnStatistics().keySet()) {
                deltaStats.putColumnStatistics(expr, ColumnStatistic.UNKNOWN);
            }
            Statistics deltaOutputStats = expression.accept(this, new EstimationContext(deltaStats.build()));
            StatisticsBuilder builder = new StatisticsBuilder(inputStats).setDeltaRowCount(0)
                    .setRowCount(deltaOutputStats.getRowCount());
            if (expression instanceof And) {
                List<Expression> conjuncts = ExpressionUtils.extractConjunction(expression);
                for (Expression conjunct : conjuncts) {
                    if (conjunct instanceof ComparisonPredicate) {
                        Statistics partial = conjunct.accept(this, new EstimationContext(inputStats));
                        if (partial.getRowCount() == 0) {
                            for (Slot slot : conjunct.getInputSlots()) {
                                builder.putColumnStatistics(slot, ColumnStatistic.UNKNOWN);
                            }
                        }
                    }

                }
            }
            outputStats = builder.build();
        }
        outputStats.enforceValid();
        return outputStats;
    }

    @Override
    public Statistics visit(Expression expr, EstimationContext context) {
        Statistics outputStats = context.statistics.withSel(DEFAULT_INEQUALITY_COEFFICIENT);
        outputStats.rescaleNumNulls(context.statistics.getRowCount());
        return outputStats;
    }

    @Override
    public Statistics visitAnd(And and, EstimationContext context) {
        List<Expression> children = and.children();
        Statistics inputStats = context.statistics;
        Statistics outputStats = inputStats;
        if (children.size() <= 1) {
            throw new IllegalArgumentException("and expression abnormal: " + and);
        }
        for (Expression child : children) {
            outputStats = child.accept(this, new EstimationContext(inputStats, context.orEvaluationMultiplier));
            outputStats.enforceValid();
            inputStats = outputStats;
        }
        return outputStats;
    }

    @Override
    public Statistics visitOr(Or or, EstimationContext context) {
        List<Expression> children = or.children();
        if (children.size() <= 1) {
            throw new IllegalArgumentException("or expression abnormal: " + or);
        }
        Set<Slot> leftInputSlots = Sets.newHashSet(children.get(0).getInputSlots());
        boolean atWorkCap = context.orEvaluationMultiplier >= MAX_OR_EVALUATION_MULTIPLIER;
        Map<Slot, Range<ComparableLiteral>> leftBounds = atWorkCap
                ? collectSlotBounds(children.get(0)) : null;
        Statistics leftStats = children.get(0).accept(this, context);
        // A predicate can return key column statistics whose ndv is larger than its output row count.
        // For example `a = b` on 1000 rows with ndv 1000 estimates one row but keeps ndv 1000 from the
        // intersected range. The children already scaled their null counts with their own selectivity, so
        // only repair the validity here instead of rescaling the null counts a second time; otherwise the
        // overlap estimated below, which uses the left child's ndv, is far too small and the union is
        // overestimated.
        leftStats.enforceValid();
        Statistics outputStats = leftStats;
        for (int i = 1; i < children.size(); i++) {
            Expression child = children.get(i);
            Set<Slot> rightInputSlots = child.getInputSlots();
            Map<Slot, Range<ComparableLiteral>> rightBounds = atWorkCap ? collectSlotBounds(child) : null;
            Statistics rightStats;
            double andStatsRowCount;
            if (leftStats.getRowCount() == 0) {
                // The conditioned overlap is already known to be zero. Do not replay the branch
                // or consume the repeated-evaluation budget for its normal estimate.
                andStatsRowCount = 0;
                rightStats = child.accept(this, context);
            } else if (atWorkCap) {
                // This path has exhausted the repeated-evaluation budget. Estimate the branch once.
                // Preserve a proven empty intersection before assuming independent selectivities.
                rightStats = child.accept(this, context);
                if (hasDisjointRanges(leftStats, rightStats, leftBounds, rightBounds)) {
                    andStatsRowCount = 0;
                } else {
                    double leftRows = leftStats.getRowCount();
                    double rightRows = rightStats.getRowCount();
                    andStatsRowCount = Math.min(leftRows, rightRows) * Math.min(1.0,
                            StatsMathUtil.divide(Math.max(leftRows, rightRows), context.statistics.getRowCount()));
                }
            } else {
                // Both visits contribute to the multiplier. The first branch above does not,
                // and scalar expression estimation or a wrapper that returns early consumes no budget.
                int childMultiplier = context.orEvaluationMultiplier * 2;
                Statistics andStats = child.accept(this, new EstimationContext(leftStats, childMultiplier));
                // Some estimations have a lower limit, which can make andStats.row > leftStats.row.
                andStatsRowCount = Math.min(andStats.getRowCount(), leftStats.getRowCount());
                rightStats = child.accept(this,
                        new EstimationContext(context.statistics, childMultiplier, context.keyColumns));
            }
            rightStats.enforceValid();
            // Independent branch estimates can sum to more than the input even when their
            // predicates are provably disjoint (for example, at an observed range endpoint).
            double rowCount = Math.min(context.statistics.getRowCount(),
                    leftStats.getRowCount() + rightStats.getRowCount() - andStatsRowCount);
            Statistics orStats = context.statistics.withRowCount(rowCount);
            // A child of the OR may be compound (nested AND/OR) and restore the input null counts of the
            // columns it does not touch. Scale them with the selectivity of this union before the key
            // columns merged below get their own null counts, otherwise a following predicate which
            // estimates from the absolute null count (e.g. `c is null`) uses the null count of the whole
            // input and overestimates the overlap with this branch.
            orStats.rescaleNumNulls(context.statistics.getRowCount());

            for (Slot slot : context.keyColumns) {
                if (leftInputSlots.contains(slot) && rightInputSlots.contains(slot)) {
                    ColumnStatistic leftColStats = leftStats.findColumnStatistics(slot);
                    ColumnStatistic rightColStats = rightStats.findColumnStatistics(slot);
                    StatisticRange leftRange = StatisticRange.from(leftColStats, slot.getDataType());
                    StatisticRange rightRange = StatisticRange.from(rightColStats, slot.getDataType());
                    StatisticRange union = leftRange.union(rightRange);
                    ColumnStatisticBuilder colBuilder = new ColumnStatisticBuilder(
                            context.statistics.findColumnStatistics(slot));
                    colBuilder.setMinValue(union.getLow()).setMinExpr(union.getLowExpr())
                            .setMaxValue(union.getHigh()).setMaxExpr(union.getHighExpr())
                            .setNdv(union.getDistinctValues());
                    double maxNumNulls = Math.max(leftColStats.numNulls, rightColStats.numNulls);
                    colBuilder.setNumNulls(Math.min(colBuilder.getCount(), maxNumNulls));
                    orStats.addColumnStats(slot, colBuilder.build());
                }
            }
            // The key column statistics merged above use the distinct values of the union range, which is
            // not bounded by the union row count. Repair them so the next child of this OR (and the
            // returned statistics) work on valid statistics.
            orStats.enforceValid();
            leftStats = orStats;
            outputStats = orStats;
            leftInputSlots.addAll(rightInputSlots);
            if (atWorkCap) {
                // An accumulated OR constrains a slot only if every preceding branch constrains it.
                leftBounds.keySet().retainAll(rightBounds.keySet());
                leftBounds.replaceAll((slot, range) -> range.span(rightBounds.get(slot)));
            }
        }
        return outputStats;
    }

    // Column statistics are estimates, not necessarily conservative bounds on the original slot
    // (for example, reversing CAST(s AS INT) = 1 cannot constrain s to the string '1').
    // Use only necessary constraints from direct slot predicates that reject NULL.
    private static Map<Slot, Range<ComparableLiteral>> collectSlotBounds(Expression expression) {
        Map<Slot, Range<ComparableLiteral>> bounds = new HashMap<>();
        for (Expression conjunct : ExpressionUtils.extractConjunction(expression)) {
            if (conjunct instanceof InPredicate) {
                collectInBounds((InPredicate) conjunct, bounds);
                continue;
            }
            if (!(conjunct instanceof ComparisonPredicate)) {
                continue;
            }
            ComparisonPredicate comparison = (ComparisonPredicate) conjunct;
            if (comparison.left() instanceof Literal) {
                comparison = comparison.commute();
            }
            if (!(comparison.left() instanceof SlotReference)
                    || !isBoundLiteral(comparison.right(), comparison.left().getDataType())) {
                continue;
            }
            Slot slot = (Slot) comparison.left();
            ComparableLiteral literal = (ComparableLiteral) comparison.right();
            Range<ComparableLiteral> range;
            if (comparison instanceof LessThan) {
                range = Range.lessThan(literal);
            } else if (comparison instanceof LessThanEqual) {
                range = Range.atMost(literal);
            } else if (comparison instanceof GreaterThan) {
                range = Range.greaterThan(literal);
            } else if (comparison instanceof GreaterThanEqual) {
                range = Range.atLeast(literal);
            } else if (comparison instanceof EqualPredicate) {
                range = Range.singleton(literal);
            } else {
                continue;
            }
            mergeSlotBound(bounds, slot, range);
        }
        return bounds;
    }

    private static void collectInBounds(InPredicate in, Map<Slot, Range<ComparableLiteral>> bounds) {
        if (!(in.getCompareExpr() instanceof SlotReference)) {
            return;
        }
        Slot slot = (Slot) in.getCompareExpr();
        DataType type = slot.getDataType();
        ComparableLiteral min = null;
        ComparableLiteral max = null;
        for (Expression option : in.getOptions()) {
            // NULL cannot make an IN predicate true.
            if (option.isNullLiteral()) {
                continue;
            }
            if (!isBoundLiteral(option, type)) {
                // A nonliteral or differently typed option may match values outside the literal hull.
                return;
            }
            ComparableLiteral literal = (ComparableLiteral) option;
            if (min == null || literal.compareTo(min) < 0) {
                min = literal;
            }
            if (max == null || literal.compareTo(max) > 0) {
                max = literal;
            }
        }
        if (min != null) {
            mergeSlotBound(bounds, slot, Range.closed(min, max));
        }
    }

    private static boolean isBoundLiteral(Expression expression, DataType type) {
        // Require matching types and exact ordering. In particular, floating-point ordering
        // of signed zero is not SQL comparison ordering. NULL and MAX_VALUE are not value endpoints.
        if (!(expression instanceof ComparableLiteral) || expression.isNullLiteral()
                || expression instanceof MaxLiteral || !type.equals(expression.getDataType())) {
            return false;
        }
        if (type.isIntegralType()) {
            return expression instanceof IntegerLikeLiteral;
        }
        return type.isDecimalLikeType() || type.isDateLikeType();
    }

    private static void mergeSlotBound(Map<Slot, Range<ComparableLiteral>> bounds,
            Slot slot, Range<ComparableLiteral> range) {
        // Either constraint alone is still necessary if the conjuncts are contradictory.
        bounds.merge(slot, range, (first, second) ->
                first.isConnected(second) ? first.intersection(second) : first);
    }

    private static boolean hasDisjointRanges(Statistics leftStats, Statistics rightStats,
            Map<Slot, Range<ComparableLiteral>> leftBounds, Map<Slot, Range<ComparableLiteral>> rightBounds) {
        for (Map.Entry<Slot, Range<ComparableLiteral>> entry : rightBounds.entrySet()) {
            Slot slot = entry.getKey();
            Range<ComparableLiteral> leftRange = leftBounds.get(slot);
            if (leftRange == null) {
                continue;
            }
            ColumnStatistic left = leftStats.findColumnStatistics(slot);
            ColumnStatistic right = rightStats.findColumnStatistics(slot);
            Range<ComparableLiteral> rightRange = entry.getValue();
            // Missing min/max statistics do not prevent a proof from the predicates themselves.
            if (hasKnownRange(left) && hasKnownRange(right)
                    && hasEmptyIntersection(slot, leftRange, rightRange)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasEmptyIntersection(Slot slot, Range<ComparableLiteral> left,
            Range<ComparableLiteral> right) {
        if (!left.isConnected(right)) {
            return true;
        }
        Range<ComparableLiteral> intersection = left.intersection(right);
        if (intersection.isEmpty()) {
            return true;
        }
        // An open interval between adjacent integers (e.g. (50, 51)) contains no slot value,
        // even though it is not empty in a continuous domain. Use exact arithmetic for BIGINT/LARGEINT.
        if (slot.getDataType().isIntegralType() && intersection.hasLowerBound() && intersection.hasUpperBound()
                && intersection.lowerBoundType() == BoundType.OPEN
                && intersection.upperBoundType() == BoundType.OPEN) {
            IntegerLikeLiteral lower = (IntegerLikeLiteral) intersection.lowerEndpoint();
            IntegerLikeLiteral upper = (IntegerLikeLiteral) intersection.upperEndpoint();
            return upper.getBigDecimalValue().subtract(lower.getBigDecimalValue()).compareTo(BigDecimal.ONE) == 0;
        }
        return false;
    }

    private static boolean hasKnownRange(ColumnStatistic stats) {
        // An omitted endpoint is represented by negative (min) or positive (max) infinity.
        // Keep rejecting unknown statistics and invalid ranges, including NaN and reversed infinities.
        return stats != null && !stats.isUnKnown() && stats.minValue <= stats.maxValue
                && stats.minValue < Double.POSITIVE_INFINITY && stats.maxValue > Double.NEGATIVE_INFINITY;
    }

    @Override
    public Statistics visitComparisonPredicate(ComparisonPredicate cp, EstimationContext context) {
        Expression left = cp.left();
        if (left instanceof SlotReference && ((SlotReference) left).getOriginalColumn().isPresent()) {
            if ("__DORIS_DELETE_SIGN__".equals(((SlotReference) left).getOriginalColumn().get().getName())) {
                return context.statistics;
            }
        }
        Expression right = cp.right();
        if (right instanceof SlotReference && ((SlotReference) right).getOriginalColumn().isPresent()) {
            if ("__DORIS_DELETE_SIGN__".equals(((SlotReference) right).getOriginalColumn().get().getName())) {
                return context.statistics;
            }
        }

        if (!left.isConstant() && !right.isConstant()) {
            return estimateColumnToColumn(cp, context);
        } else {
            if (left.isConstant()) {
                cp = cp.commute();
            }
            return estimateColumnToConstant(cp, context);
        }
    }

    private Statistics estimateColumnLessThanConstant(LessThan cp, DataType dataType,
            ColumnStatistic leftStats, ColumnStatistic rightStats, EstimationContext context) {
        Preconditions.checkArgument(cp.right().isConstant(), "right hand should be const: " + cp.right());
        if (leftStats.isUnKnown || rightStats.isUnKnown) {
            Statistics outputStats = context.statistics.withSel(DEFAULT_INEQUALITY_COEFFICIENT);
            outputStats.rescaleNumNulls(context.statistics.getRowCount());
            return outputStats;
        }
        Preconditions.checkArgument(rightStats.minValue == rightStats.maxValue,
                "stats for const is not valid: " + rightStats);

        double selectivity;
        ColumnStatisticBuilder filterKeyColStatsBuilder = new ColumnStatisticBuilder(leftStats);
        if (leftStats.minValue >= rightStats.maxValue) {
            filterKeyColStatsBuilder.setMinExpr(null)
                    .setMinValue(Double.NEGATIVE_INFINITY)
                    .setMaxExpr(rightStats.maxExpr)
                    .setMaxValue(rightStats.maxValue)
                    .setNdv(0.0);
            selectivity = 0.0;
        } else if (leftStats.maxValue < rightStats.maxValue) {
            selectivity = 1.0;
        } else {
            filterKeyColStatsBuilder
                    .setMaxValue(rightStats.maxValue)
                    .setMaxExpr(rightStats.maxExpr);
            if (dataType instanceof RangeScalable
                    && Double.isFinite(leftStats.maxValue)
                    && Double.isFinite(leftStats.minValue)) {
                selectivity = dataType.rangeLength(rightStats.maxValue, leftStats.minValue)
                        / dataType.rangeLength(leftStats.maxValue, leftStats.minValue);
            } else {
                selectivity = DEFAULT_INEQUALITY_COEFFICIENT;
            }
        }

        Map<Literal, Float> matchedHotValues = new HashMap<>();
        Map<Literal, Float> missMatchedHotValues = new HashMap<>();
        if (leftStats.getHotValues() != null) {
            for (Literal key : leftStats.getHotValues().keySet()) {
                if (key.getDouble() < rightStats.maxValue) {
                    matchedHotValues.put(key, leftStats.getHotValues().get(key));
                } else {
                    missMatchedHotValues.put(key, leftStats.getHotValues().get(key));
                }
            }
        }
        return computeRangeFilterStatistics(cp, leftStats, context, selectivity,
                filterKeyColStatsBuilder, matchedHotValues,
                missMatchedHotValues);
    }

    private Statistics estimateColumnLessThanEqualConstant(LessThanEqual cp, DataType dataType,
            ColumnStatistic leftStats, ColumnStatistic rightStats, EstimationContext context) {
        Preconditions.checkArgument(cp.right().isConstant(), "right hand should be const: " + cp.right());
        if (leftStats.isUnKnown || rightStats.isUnKnown) {
            Statistics outputStats = context.statistics.withSel(DEFAULT_INEQUALITY_COEFFICIENT);
            outputStats.rescaleNumNulls(context.statistics.getRowCount());
            return outputStats;
        }

        double selectivity;
        ColumnStatisticBuilder filterKeyColStatsBuilder = new ColumnStatisticBuilder(leftStats);
        if (leftStats.minValue > rightStats.maxValue) {
            filterKeyColStatsBuilder.setMinExpr(null)
                    .setMinValue(Double.NEGATIVE_INFINITY)
                    .setMaxExpr(rightStats.maxExpr)
                    .setMaxValue(rightStats.maxValue)
                    .setNdv(0.0);
            selectivity = 0.0;
        } else if (leftStats.maxValue <= rightStats.maxValue) {
            selectivity = 1.0;
        } else {
            filterKeyColStatsBuilder
                    .setMaxValue(rightStats.maxValue)
                    .setMaxExpr(rightStats.maxExpr);
            if (dataType instanceof RangeScalable
                    && Double.isFinite(leftStats.maxValue)
                    && Double.isFinite(leftStats.minValue)) {
                if (rightStats.maxValue == leftStats.minValue) {
                    selectivity = 1.0 / leftStats.ndv;
                } else {
                    selectivity = dataType.rangeLength(rightStats.maxValue, leftStats.minValue)
                            / dataType.rangeLength(leftStats.maxValue, leftStats.minValue);
                }
            } else {
                selectivity = DEFAULT_INEQUALITY_COEFFICIENT;
            }
        }

        Map<Literal, Float> matchedHotValues = new HashMap<>();
        Map<Literal, Float> missMatchedHotValues = new HashMap<>();
        if (leftStats.getHotValues() != null) {
            for (Literal key : leftStats.getHotValues().keySet()) {
                if (key.getDouble() <= rightStats.maxValue) {
                    matchedHotValues.put(key, leftStats.getHotValues().get(key));
                } else {
                    missMatchedHotValues.put(key, leftStats.getHotValues().get(key));
                }
            }
        }
        return computeRangeFilterStatistics(cp, leftStats, context, selectivity,
                filterKeyColStatsBuilder, matchedHotValues,
                missMatchedHotValues);
    }

    private Statistics estimateColumnGreaterThanConstant(GreaterThan cp, DataType dataType,
            ColumnStatistic leftStats, ColumnStatistic rightStats, EstimationContext context) {
        Preconditions.checkArgument(cp.right().isConstant(), "right hand should be const: " + cp.right());
        if (leftStats.isUnKnown || rightStats.isUnKnown) {
            Statistics outputStats = context.statistics.withSel(DEFAULT_INEQUALITY_COEFFICIENT);
            outputStats.rescaleNumNulls(context.statistics.getRowCount());
            return outputStats;
        }
        Preconditions.checkArgument(rightStats.minValue == rightStats.maxValue,
                "stats for const is not valid: " + rightStats);

        double selectivity;
        ColumnStatisticBuilder filterKeyColStatsBuilder = new ColumnStatisticBuilder(leftStats);
        if (leftStats.minValue > rightStats.maxValue) {
            selectivity = 1.0;
        } else if (leftStats.maxValue <= rightStats.maxValue) {
            filterKeyColStatsBuilder
                    .setMaxExpr(null)
                    .setMaxValue(Double.POSITIVE_INFINITY)
                    .setMinExpr(rightStats.maxExpr)
                    .setMinValue(rightStats.maxValue);
            selectivity = 0.0;
        } else {
            filterKeyColStatsBuilder
                    .setMinValue(rightStats.maxValue)
                    .setMinExpr(rightStats.maxExpr);
            if (dataType instanceof RangeScalable
                    && Double.isFinite(leftStats.maxValue)
                    && Double.isFinite(leftStats.minValue)) {
                selectivity = (dataType.rangeLength(leftStats.maxValue, rightStats.maxValue))
                        / dataType.rangeLength(leftStats.maxValue, leftStats.minValue);
            } else {
                selectivity = DEFAULT_INEQUALITY_COEFFICIENT;
            }
        }

        Map<Literal, Float> matchedHotValues = new HashMap<>();
        Map<Literal, Float> missMatchedHotValues = new HashMap<>();
        if (leftStats.getHotValues() != null) {
            for (Literal key : leftStats.getHotValues().keySet()) {
                if (key.getDouble() > rightStats.maxValue) {
                    matchedHotValues.put(key, leftStats.getHotValues().get(key));
                } else {
                    missMatchedHotValues.put(key, leftStats.getHotValues().get(key));
                }
            }
        }

        return computeRangeFilterStatistics(cp, leftStats, context, selectivity,
                filterKeyColStatsBuilder, matchedHotValues,
                missMatchedHotValues);
    }

    private Statistics estimateColumnGreaterThanEqualConstant(GreaterThanEqual cp, DataType dataType,
            ColumnStatistic leftStats, ColumnStatistic rightStats, EstimationContext context) {
        Preconditions.checkArgument(cp.right().isConstant(), "right hand should be const: " + cp.right());
        if (leftStats.isUnKnown || rightStats.isUnKnown) {
            Statistics outputStats = context.statistics.withSel(DEFAULT_INEQUALITY_COEFFICIENT);
            outputStats.rescaleNumNulls(context.statistics.getRowCount());
            return outputStats;
        }
        Preconditions.checkArgument(rightStats.minValue == rightStats.maxValue,
                "stats for const is not valid: " + rightStats);

        double selectivity;
        ColumnStatisticBuilder filterKeyColStatsBuilder = new ColumnStatisticBuilder(leftStats);
        if (leftStats.minValue >= rightStats.maxValue) {
            selectivity = 1.0;
        } else if (leftStats.maxValue < rightStats.minValue) {
            filterKeyColStatsBuilder
                    .setMaxExpr(null)
                    .setMaxValue(Double.POSITIVE_INFINITY)
                    .setMinExpr(rightStats.maxExpr)
                    .setMinValue(rightStats.maxValue);
            selectivity = 0.0;
        } else {
            filterKeyColStatsBuilder
                    .setMinValue(rightStats.maxValue)
                    .setMinExpr(rightStats.maxExpr);
            if (dataType instanceof RangeScalable
                    && Double.isFinite(leftStats.maxValue)
                    && Double.isFinite(leftStats.minValue)) {
                if (leftStats.maxValue == rightStats.maxValue) {
                    selectivity = 1.0 / leftStats.ndv;
                } else {
                    selectivity = dataType.rangeLength(leftStats.maxValue, rightStats.maxValue)
                            / dataType.rangeLength(leftStats.maxValue, leftStats.minValue);
                }
            } else {
                selectivity = DEFAULT_INEQUALITY_COEFFICIENT;
            }
        }

        Map<Literal, Float> matchedHotValues = new HashMap<>();
        Map<Literal, Float> missMatchedHotValues = new HashMap<>();
        if (leftStats.getHotValues() != null) {
            for (Literal key : leftStats.getHotValues().keySet()) {
                if (key.getDouble() >= rightStats.maxValue) {
                    matchedHotValues.put(key, leftStats.getHotValues().get(key));
                } else {
                    missMatchedHotValues.put(key, leftStats.getHotValues().get(key));
                }
            }
        }

        return computeRangeFilterStatistics(cp, leftStats, context, selectivity,
                filterKeyColStatsBuilder, matchedHotValues,
                missMatchedHotValues);
    }

    @NotNull
    private Statistics computeRangeFilterStatistics(ComparisonPredicate cp, ColumnStatistic leftStats,
            EstimationContext context,
            double selectivity, ColumnStatisticBuilder filterKeyColStatsBuilder, Map<Literal, Float> matchedHotValues,
            Map<Literal, Float> missMatchedHotValues) {
        // compute ndv
        int hotValueCount = leftStats.getHotValues() == null ? 0 : leftStats.getHotValues().size();
        double ndv = (leftStats.ndv - hotValueCount) * selectivity + matchedHotValues.size();
        filterKeyColStatsBuilder.setNdv(ndv);

        // compute selectivity
        double matchedHotValueRatio = matchedHotValues.values().stream().mapToDouble(x -> x).sum();
        double nonHotValueRatio = 1.0 - matchedHotValueRatio
                - missMatchedHotValues.values().stream().mapToDouble(x -> x).sum();

        if (matchedHotValues.isEmpty()) {
            selectivity = nonHotValueRatio * selectivity;
            filterKeyColStatsBuilder.setHotValues(null);
        } else {
            selectivity = nonHotValueRatio * selectivity + matchedHotValueRatio;
            filterKeyColStatsBuilder.setHotValues(matchedHotValues);
        }

        selectivity = Math.min(selectivity, 1.0);
        selectivity = Math.max(selectivity, 0.0);

        if (selectivity > 0.0) {
            selectivity = Math.max(selectivity, RANGE_SELECTIVITY_THRESHOLD);
        }

        selectivity = getNotNullSelectivity(leftStats.numNulls,
                context.statistics.getRowCount(), leftStats.ndv, selectivity);

        filterKeyColStatsBuilder.setNumNulls(0);

        Statistics filterStatistics = context.statistics.withSel(selectivity);

        filterStatistics.addColumnStats(cp.left(), filterKeyColStatsBuilder.build());
        filterStatistics.rescaleNumNulls(context.statistics.getRowCount());
        return filterStatistics;
    }

    private Statistics estimateColumnToConstant(ComparisonPredicate cp, EstimationContext context) {
        ColumnStatistic statsForLeft = ExpressionEstimation.estimate(cp.left(), context.statistics);
        ColumnStatistic statsForRight = ExpressionEstimation.estimate(cp.right(), context.statistics);
        if (statsForLeft.isUnKnown) {
            Statistics outputStats = context.statistics.withSel(DEFAULT_INEQUALITY_COEFFICIENT);
            outputStats.rescaleNumNulls(context.statistics.getRowCount());
            return outputStats;
        }
        // A > cast (1 as xxx), min/max of cast is +infinity/-infinity
        // regard the stats for cast as UNKNOWN
        if (statsForRight.minValue != statsForRight.maxValue || statsForRight.isMinMaxInvalid()) {
            statsForRight = ColumnStatistic.UNKNOWN;
        }
        if (cp instanceof EqualPredicate) {
            return estimateColumnEqualToConstant(cp, statsForLeft, statsForRight, context);
        } else {
            // literal Map used to covert dateLiteral back to stringLiteral
            Map<LiteralExpr, StringLiteral> literalMap = new HashMap<>();
            DataType compareType = cp.left().getDataType();
            Optional<ColumnStatistic> statsForLeftMayConvertedOpt =
                    tryConvertStringColStatsToDateColStats(statsForLeft, literalMap);
            Optional<ColumnStatistic> statsForRightMayConvertedOpt = (statsForLeftMayConvertedOpt.isPresent())
                    ? tryConvertStringColStatsToDateColStats(statsForRight, literalMap)
                    : Optional.empty();

            boolean converted = false;
            ColumnStatistic statsForLeftMayConverted = statsForLeft;
            ColumnStatistic statsForRightMayConverted = statsForRight;
            if (statsForLeftMayConvertedOpt.isPresent() && statsForRightMayConvertedOpt.isPresent()
                    && statsForRightMayConvertedOpt.get().minExpr.getType()
                    == statsForLeftMayConvertedOpt.get().minExpr.getType()) {
                // string type is converted to date type
                converted = true;
                compareType = DateTimeType.INSTANCE;
                statsForLeftMayConverted = statsForLeftMayConvertedOpt.get();
                statsForRightMayConverted = statsForRightMayConvertedOpt.get();
            }

            Statistics result;
            if (cp instanceof LessThan) {
                result = estimateColumnLessThanConstant((LessThan) cp, compareType, statsForLeftMayConverted,
                        statsForRightMayConverted, context);
            } else if (cp instanceof LessThanEqual) {
                result = estimateColumnLessThanEqualConstant((LessThanEqual) cp, compareType, statsForLeftMayConverted,
                        statsForRightMayConverted, context);
            } else if (cp instanceof GreaterThan) {
                result = estimateColumnGreaterThanConstant((GreaterThan) cp, compareType, statsForLeftMayConverted,
                        statsForRightMayConverted, context);
            } else if (cp instanceof GreaterThanEqual) {
                result = estimateColumnGreaterThanEqualConstant((GreaterThanEqual) cp,
                        compareType, statsForLeftMayConverted,
                        statsForRightMayConverted, context);
            } else {
                throw new RuntimeException(String.format("Unexpected expression : %s", cp.toSql()));
            }
            if (converted) {
                // convert min/max of left.colStats back to string type
                ColumnStatistic newLeftStats = result.findColumnStatistics(cp.left());
                result.addColumnStats(cp.left(), convertDateColStatsToStringColStats(newLeftStats, literalMap));
            }
            return result;
        }
    }

    private ColumnStatistic convertDateColStatsToStringColStats(ColumnStatistic colStats,
            Map<LiteralExpr, StringLiteral> literalMap) {
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(colStats);
        if (colStats.minExpr != null) {
            builder.setMinExpr(literalMap.get(colStats.minExpr))
                    .setMinValue(StringLikeLiteral.getDouble(colStats.minExpr.getStringValue()));
        } else {
            builder.setMinExpr(null)
                    .setMinValue(Double.NEGATIVE_INFINITY);
        }

        if (colStats.maxExpr != null) {
            builder.setMaxExpr(literalMap.get(colStats.maxExpr))
                    .setMaxValue(StringLikeLiteral.getDouble(colStats.maxExpr.toString()));
        } else {
            builder.setMaxExpr(null)
                    .setMaxValue(Double.POSITIVE_INFINITY);
        }
        if (colStats.hotValues != null) {
            Map<Literal, Float> newHotValues = new HashMap<>();
            for (Literal hot : colStats.hotValues.keySet()) {
                org.apache.doris.nereids.trees.expressions.literal.StringLiteral newHot =
                        new org.apache.doris.nereids.trees.expressions.literal.StringLiteral(hot.getStringValue());
                newHotValues.put(newHot, colStats.hotValues.get(hot));
            }
            builder.setHotValues(newHotValues);
        }
        return builder.build();
    }

    private Optional<ColumnStatistic> tryConvertStringColStatsToDateColStats(ColumnStatistic colStats,
            Map<LiteralExpr, StringLiteral> literalMap) {
        if (colStats.minExpr == null || colStats.maxExpr == null) {
            return Optional.empty();
        }
        if (!(colStats.minExpr instanceof StringLiteral) || !(colStats.maxExpr instanceof StringLiteral)) {
            return Optional.empty();
        }
        Optional<LiteralExpr> newMinExpr = tryConvertStrLiteralToDateLiteral(colStats.minExpr);
        if (!newMinExpr.isPresent()) {
            return Optional.empty();
        }
        Optional<LiteralExpr> newMaxExpr = tryConvertStrLiteralToDateLiteral(colStats.maxExpr);
        if (!newMaxExpr.isPresent()) {
            return Optional.empty();
        }
        if (newMaxExpr.get().getType() != newMinExpr.get().getType()) {
            return Optional.empty();
        }
        literalMap.put(newMinExpr.get(), (StringLiteral) colStats.minExpr);
        literalMap.put(newMaxExpr.get(), (StringLiteral) colStats.maxExpr);

        Map<Literal, Float> newHotValues = new HashMap<>();
        if (colStats.hotValues != null) {
            for (Literal oneHot : colStats.hotValues.keySet()) {
                try {
                    Literal oneHotDate = newMinExpr.get().getType().isTimeStampNs()
                            ? new org.apache.doris.nereids.trees.expressions.literal.TimeStampNsLiteral(
                                    oneHot.getStringValue())
                            : new DateTimeLiteral(oneHot.getStringValue());
                    newHotValues.put(oneHotDate,
                                colStats.hotValues.get(oneHot));
                } catch (Exception e) {
                    return Optional.empty();
                }
            }
        }

        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(colStats);
        return Optional.of(builder.setMinValue(getDoubleValueAsDateTime(newMinExpr.get()))
                .setMinExpr(newMinExpr.get())
                .setMaxValue(getDoubleValueAsDateTime(newMaxExpr.get()))
                .setMaxExpr(newMaxExpr.get())
                .setHotValues(newHotValues.isEmpty() ? null : newHotValues)
                .build());
    }

    private Optional<LiteralExpr> tryConvertStrLiteralToDateLiteral(LiteralExpr literal) {
        if (literal == null) {
            return Optional.empty();
        }
        if (!(literal instanceof StringLiteral)) {
            return Optional.empty();
        }

        LiteralExpr dt = null;
        try {
            dt = DateLiteralUtils.createLiteral(literal.getStringValue(), null);
            dt.checkValueValid();
        } catch (Exception e) {
            // ignore
        }
        return dt == null ? Optional.empty() : Optional.of(dt);
    }

    private double getDoubleValueAsDateTime(LiteralExpr literal) {
        if (literal instanceof DateLiteral) {
            return ((DateLiteral) literal).getDoubleValueAsDateTime();
        }
        Preconditions.checkState(literal instanceof TimeStampNsLiteral,
                "Expected a date-like literal, but got %s", literal.getClass());
        return ((TimeStampNsLiteral) literal).getDoubleValueAsDateTime();
    }

    private Statistics estimateColumnEqualToConstant(ComparisonPredicate cp, ColumnStatistic statsForLeft,
            ColumnStatistic statsForRight, EstimationContext context) {
        double selectivity = DEFAULT_ISNULL_SELECTIVITY;
        if (statsForLeft.isUnKnown) {
            selectivity = DEFAULT_INEQUALITY_COEFFICIENT;
        } else {
            double ndv = statsForLeft.ndv;
            double numNulls = statsForLeft.numNulls;
            double rowCount = context.statistics.getRowCount();
            if (statsForRight.isUnKnown) {
                if (ndv >= 1.0) {
                    selectivity = 1.0 / ndv;
                } else {
                    selectivity = DEFAULT_INEQUALITY_COEFFICIENT;
                }
            } else {
                double val = statsForRight.maxValue;
                if (val > statsForLeft.maxValue || val < statsForLeft.minValue) {
                    // TODO: make sure left's stats is RangeScalable whose min/max is trustable.
                    // The equal to constant doesn't rely on the range, so maybe safe here.
                    selectivity = 0.0;
                } else if (ndv >= 1.0) {
                    selectivity = StatsMathUtil.minNonNaN(1.0, 1.0 / ndv);
                    if (statsForLeft.getHotValues() != null && cp.child(1) instanceof Literal) {
                        Literal constHand = (Literal) cp.child(1);
                        for (Literal hot : statsForLeft.getHotValues().keySet()) {
                            try {
                                // stats-derive may be applied before type coercion. so we need to try to catch
                                // comparison exception. for example: boolean compare with int
                                if (((ComparableLiteral) hot).compareTo((ComparableLiteral) constHand) == 0) {
                                    selectivity = statsForLeft.getHotValues().get(hot);
                                    break;
                                }
                            } catch (Exception e) {
                                // ignore
                            }
                        }
                    }
                } else {
                    selectivity = DEFAULT_INEQUALITY_COEFFICIENT;
                }
                selectivity = getNotNullSelectivity(numNulls, rowCount, ndv, selectivity);
            }
        }
        Statistics equalStats = context.statistics.withSel(selectivity);
        Expression left = cp.left();
        equalStats.addColumnStats(left, statsForRight);
        context.addKeyIfSlot(left);
        if (!(left instanceof SlotReference)) {
            left.accept(new ColumnStatsAdjustVisitor(), equalStats);
        }
        // normalize column statistics here to sync numNulls by proportion and ndv by current row count
        equalStats.rescaleNumNulls(context.statistics.getRowCount());
        return equalStats;
    }

    private Statistics estimateColumnToColumn(ComparisonPredicate cp, EstimationContext context) {
        Expression left = cp.left();
        Expression right = cp.right();
        ColumnStatistic statsForLeft = ExpressionEstimation.estimate(left, context.statistics);
        ColumnStatistic statsForRight = ExpressionEstimation.estimate(right, context.statistics);
        if (cp instanceof EqualPredicate) {
            return estimateColumnEqualToColumn(left, statsForLeft, right, statsForRight,
                    cp instanceof NullSafeEqual, context);
        } else if (cp instanceof GreaterThan || cp instanceof GreaterThanEqual) {
            return estimateColumnLessThanColumn(right, statsForRight, left, statsForLeft, context);
        } else if (cp instanceof LessThan || cp instanceof LessThanEqual) {
            return estimateColumnLessThanColumn(left, statsForLeft, right, statsForRight, context);
        } else {
            return context.statistics;
        }
    }

    private Map<Literal, Float> computeHotValuesForInPredicates(ColumnStatistic colStats,
                                                                List<Literal> options) {
        if (colStats.getHotValues() != null) {
            Map<Literal, Float> hotValues = colStats.getHotValues();
            Map<Literal, Float> matchedHotValues = new HashMap<>();
            for (Expression option : options) {
                try {
                    for (Map.Entry<Literal, Float> entry : hotValues.entrySet()) {
                        if (((ComparableLiteral) entry.getKey()).compareTo((ComparableLiteral) option) == 0) {
                            matchedHotValues.put(entry.getKey(), entry.getValue());
                            break;
                        }
                    }
                } catch (Exception e) {
                    // ignore
                }
            }
            if (!matchedHotValues.isEmpty()) {
                return matchedHotValues;
            }
        }
        return null;
    }

    private ColumnStatistic updateInPredicateColumnStatistics(InPredicate inPredicate, EstimationContext context,
            ColumnStatistic compareExprStats) {
        List<Expression> options = inPredicate.getOptions();
        ColumnStatisticBuilder compareExprStatsBuilder = new ColumnStatisticBuilder(compareExprStats);

        if (!compareExprStats.isMinMaxInvalid()) {
            // init minOption and maxOption by compareExpr.max and compareExpr.min respectively,
            // and then adjust min/max by options
            double minOptionValue = compareExprStats.maxValue;
            double maxOptionValue = compareExprStats.minValue;
            LiteralExpr minOptionLiteral = compareExprStats.maxExpr;
            LiteralExpr maxOptionLiteral = compareExprStats.minExpr;
            /* suppose A.(min, max) = (0, 10), A.ndv=10
             A in ( 1, 2, 5, 100):
                  validInOptCount = 3, that is (1, 2, 5)
                  table selectivity = 3/10
                  A.min = 1, A.max=5
                  A.selectivity = 3/5
                  A.ndv = 3
             A not in (1, 2, 3, 100):
                  validInOptCount = 10 - 3
                  we assume that 1, 2, 3 exist in A
                  A.ndv = 10 - 3 = 7
                  table selectivity = 7/10
                  A.(min, max) not changed
                  A.selectivity = 7/10
            */
            int validInOptCount = 0;
            int nonLiteralOptionCount = 0;
            List<Literal> literalOptions = new ArrayList<>();
            for (Expression option : options) {
                ColumnStatistic optionStats = ExpressionEstimation.estimate(option, context.statistics);
                if (option instanceof Literal) {
                    // remove the options which is out of compareExpr.range
                    Preconditions.checkState(Math.abs(optionStats.maxValue - optionStats.minValue) < 1e-06,
                            "literal's min/max doesn't equal");
                    literalOptions.add((Literal) option);
                    double constValue = optionStats.maxValue;
                    if (compareExprStats.minValue <= constValue && compareExprStats.maxValue >= constValue) {
                        validInOptCount++;
                        LiteralExpr optionLiteralExpr = ((Literal) option).toLegacyLiteral();
                        if (maxOptionLiteral == null || optionLiteralExpr.compareTo(maxOptionLiteral) >= 0) {
                            maxOptionLiteral = optionLiteralExpr;
                            maxOptionValue = constValue;
                        }

                        if (minOptionLiteral == null || optionLiteralExpr.compareTo(minOptionLiteral) <= 0) {
                            minOptionLiteral = optionLiteralExpr;
                            minOptionValue = constValue;
                        }
                    }
                } else {
                    nonLiteralOptionCount++;
                }
            }
            if (!literalOptions.isEmpty() && compareExprStats.getHotValues() != null) {
                Map<Literal, Float> matchedHotValues =
                        computeHotValuesForInPredicates(compareExprStats, literalOptions);
                compareExprStatsBuilder.setHotValues(matchedHotValues);
            }
            if (nonLiteralOptionCount > 0) {
                // A in (x+1, ...)
                // "x+1" is not literal, and if const-fold can not handle it, it blocks estimation of min/max value.
                // and hence, we do not adjust compareExpr.stats.range.
                int newNdv = nonLiteralOptionCount + validInOptCount;
                if (newNdv < compareExprStats.ndv) {
                    compareExprStatsBuilder.setNdv(newNdv);
                }
            } else {
                maxOptionValue = Math.min(maxOptionValue, compareExprStats.maxValue);
                minOptionValue = Math.max(minOptionValue, compareExprStats.minValue);
                compareExprStatsBuilder.setMaxValue(maxOptionValue);
                compareExprStatsBuilder.setMaxExpr(maxOptionLiteral);
                compareExprStatsBuilder.setMinValue(minOptionValue);
                compareExprStatsBuilder.setMinExpr(minOptionLiteral);
                if (validInOptCount < compareExprStats.ndv) {
                    compareExprStatsBuilder.setNdv(validInOptCount);
                }
            }
        } else {
            // other types, such as string type, using option's size to estimate
            // min/max will not be updated
            compareExprStatsBuilder.setNdv(Math.min(options.size(), compareExprStats.getOriginalNdv()));
        }
        compareExprStatsBuilder.setNumNulls(0);
        return compareExprStatsBuilder.build();
    }

    @Override
    public Statistics visitInPredicate(InPredicate inPredicate, EstimationContext context) {
        Expression compareExpr = inPredicate.getCompareExpr();
        ColumnStatistic compareExprStats = ExpressionEstimation.estimate(compareExpr, context.statistics);
        if (compareExprStats.isUnKnown || compareExpr instanceof Function) {
            Statistics outputStats = context.statistics.withSel(DEFAULT_IN_COEFFICIENT);
            outputStats.rescaleNumNulls(context.statistics.getRowCount());
            return outputStats;
        }

        List<Expression> options = inPredicate.getOptions();
        ColumnStatistic newCompareExprStats = updateInPredicateColumnStatistics(inPredicate, context, compareExprStats);
        double selectivity;
        if (!newCompareExprStats.isMinMaxInvalid()) {
            if (newCompareExprStats.getHotValues() == null) {
                selectivity = Statistics.getValidSelectivity(
                        Math.min(StatsMathUtil.divide(newCompareExprStats.ndv, compareExprStats.ndv), 1));
            } else {
                double nonHotRatio = 1
                        - compareExprStats.getHotValues().values().stream().mapToDouble(x -> x).sum();
                if (nonHotRatio > 0) {
                    double nonHotSel = nonHotRatio
                            * (newCompareExprStats.ndv - newCompareExprStats.getHotValues().size())
                            / (compareExprStats.ndv - compareExprStats.getHotValues().size());
                    double hotSel = newCompareExprStats.getHotValues().values().stream().mapToDouble(x -> x).sum();
                    selectivity = nonHotSel + hotSel;
                } else {
                    selectivity = newCompareExprStats.getHotValues().values().stream().mapToDouble(x -> x).sum();
                }
            }
        } else {
            selectivity = Statistics.getValidSelectivity(
                    Math.min(options.size() / compareExprStats.getOriginalNdv(), 1));
        }

        Statistics estimated = new StatisticsBuilder(context.statistics).build();
        selectivity = getNotNullSelectivity(compareExprStats.numNulls, estimated.getRowCount(),
                compareExprStats.ndv, selectivity);
        estimated = estimated.withSel(selectivity);
        estimated.rescaleNumNulls(context.statistics.getRowCount());
        // add the statistics of the in predicate column after the null counts are scaled
        estimated.addColumnStats(compareExpr, newCompareExprStats);
        context.addKeyIfSlot(compareExpr);
        return estimated;
    }

    // Right Now, we just assume the selectivity is 1 when stats is Unknown
    private Statistics handleUnknownCase(EstimationContext context) {
        return context.statistics;
    }

    @Override
    public Statistics visitNot(Not not, EstimationContext context) {
        if (context.statistics.isInputSlotsUnknown(not.getInputSlots())) {
            return handleUnknownCase(context);
        }
        Expression child = not.child();
        Statistics childStats = child.accept(this, context);
        childStats.enforceValid();
        double rowCount = context.statistics.getRowCount() - childStats.getRowCount();
        if (child instanceof InPredicate
                && Precision.equals(childStats.getRowCount(), context.statistics.getRowCount(), 0.000001)) {
            // [not in rows] = [total rows] - [in rows], while [in rows] is usually over-estimated when the
            // options cover the whole ndv or the ndv statistics is inaccurate, which makes [not in rows]
            // under-estimated to nearly 0. Following starrocks, fall back to a default coefficient to
            // avoid the not-in rows being too small.
            rowCount = context.statistics.getRowCount() * (1 - DEFAULT_IN_COEFFICIENT);
        }
        //if estimated rowCount is 0, adjust to 1 to make upper join reorder reasonable.
        rowCount = Math.max(rowCount, 1);
        StatisticsBuilder statisticsBuilder = new StatisticsBuilder(context.statistics).setRowCount(rowCount);
        // update key col stats
        for (Slot slot : not.child().getInputSlots()) {
            ColumnStatistic originColStats = context.statistics.findColumnStatistics(slot);
            ColumnStatistic childColStats = childStats.findColumnStatistics(slot);
            if (context.isKeySlot(slot)) {
                ColumnStatisticBuilder colBuilder = new ColumnStatisticBuilder(childColStats);
                // update column stats for
                // 1. not (A=B)
                // 2. not A in (...)
                // 3. not A is null
                // 4. not A like XXX
                // 5. not array_contains([xx, xx], xx)
                colBuilder.setNumNulls(0);

                if (child instanceof Like) {
                    rowCount = context.statistics.getRowCount() - childStats.getRowCount();
                    colBuilder.setNdv(Math.max(1.0, originColStats.ndv - childColStats.ndv));
                } else if (child instanceof InPredicate) {
                    colBuilder.setNdv(Math.max(1.0, originColStats.ndv - childColStats.ndv));
                    colBuilder.setMinValue(originColStats.minValue)
                            .setMinExpr(originColStats.minExpr)
                            .setMaxValue(originColStats.maxValue)
                            .setMaxExpr(originColStats.maxExpr);
                } else if (child instanceof IsNull) {
                    colBuilder.setNdv(originColStats.ndv);
                    colBuilder.setMinValue(originColStats.minValue)
                            .setMinExpr(originColStats.minExpr)
                            .setMaxValue(originColStats.maxValue)
                            .setMaxExpr(originColStats.maxExpr);
                } else if (child instanceof EqualPredicate) {
                    colBuilder.setNdv(Math.max(1.0, originColStats.ndv - childColStats.ndv));
                    colBuilder.setMinValue(originColStats.minValue)
                            .setMinExpr(originColStats.minExpr)
                            .setMaxValue(originColStats.maxValue)
                            .setMaxExpr(originColStats.maxExpr);
                } else if (child instanceof Match) {
                    rowCount = context.statistics.getRowCount() - childStats.getRowCount();
                    colBuilder.setNdv(Math.max(1.0, originColStats.ndv - childColStats.ndv));
                } else {
                    rowCount = context.statistics.getRowCount() - childStats.getRowCount();
                    colBuilder.setIsUnknown(true);
                }
                if (not.child().getInputSlots().size() == 1 && !(child instanceof IsNull)) {
                    // only consider the single column numNull, otherwise, ignore
                    rowCount = Math.max(rowCount - originColStats.numNulls, 1);
                    statisticsBuilder.setRowCount(rowCount);
                }
                // update hot values
                Map<Literal, Float> origHots = originColStats.getHotValues();
                if (origHots != null) {
                    Map<Literal, Float> childHots = childColStats.getHotValues();
                    Map<Literal, Float> newHotValues = new HashMap<>();
                    if (childHots != null) {
                        for (Literal hot : origHots.keySet()) {
                            if (!childHots.containsKey(hot)) {
                                newHotValues.put(hot, origHots.get(hot));
                            }
                        }
                        colBuilder.setHotValues(newHotValues);
                    } else {
                        newHotValues.putAll(origHots);
                    }
                    colBuilder.setHotValues(newHotValues);
                }
                statisticsBuilder.putColumnStatistics(slot, colBuilder.build());
            }
        }

        Statistics outputStats = statisticsBuilder.build();
        outputStats.rescaleNumNulls(context.statistics.getRowCount());
        return outputStats;
    }

    private boolean doubleNearlyEqual(double a, double b) {
        return Math.abs(a - b) < 0.01;
    }

    private boolean isOnBase(Expression child, EstimationContext context) {
        ColumnStatistic colStats = context.statistics.findColumnStatistics(child);
        if (colStats != null && !colStats.isUnKnown() && colStats.getOriginal() != null) {
            ColumnStatistic original = colStats.getOriginal();
            return doubleNearlyEqual(original.count, colStats.count)
                    && doubleNearlyEqual(colStats.ndv, original.ndv);
        }
        return false;
    }

    @Override
    public Statistics visitIsNull(IsNull isNull, EstimationContext context) {
        ColumnStatistic childColStats = ExpressionEstimation.estimate(isNull.child(), context.statistics);
        if (childColStats.isUnKnown()) {
            double row = context.statistics.getRowCount() * DEFAULT_ISNULL_SELECTIVITY;
            Statistics outputStats = new StatisticsBuilder(context.statistics).setRowCount(row).build();
            outputStats.rescaleNumNulls(context.statistics.getRowCount());
            return outputStats;
        }
        double outputRowCount = Math.min(childColStats.numNulls, context.statistics.getRowCount());
        if (!isOnBase(isNull.child(), context)) {
            // for is null on base table, use the numNulls, otherwise
            // nulls will be generated such as outer join and then we do a protection
            Expression child = isNull.child();
            Statistics childStats = child.accept(this, context);
            childStats.enforceValid();
            outputRowCount = Math.max(childStats.getRowCount() * DEFAULT_ISNULL_SELECTIVITY, outputRowCount);
            outputRowCount = Math.max(outputRowCount,
                    Math.min(1, childStats.getRowCount()));
        }

        ColumnStatisticBuilder colBuilder = new ColumnStatisticBuilder(childColStats);
        colBuilder.setNumNulls(outputRowCount)
                .setMaxValue(Double.POSITIVE_INFINITY)
                .setMinValue(Double.NEGATIVE_INFINITY)
                .setNdv(0)
                .setHotValues(null);
        Statistics filterStatistics = new StatisticsBuilder(context.statistics)
                .setRowCount(outputRowCount).build();
        filterStatistics.rescaleNumNulls(context.statistics.getRowCount());
        filterStatistics.addColumnStats(isNull.child(), colBuilder.build());
        context.addKeyIfSlot(isNull.child());
        return filterStatistics;
    }

    static class EstimationContext {
        private final Statistics statistics;
        private final int orEvaluationMultiplier;
        private final Set<Slot> keyColumns;

        public EstimationContext(Statistics statistics) {
            this(statistics, 1);
        }

        private EstimationContext(Statistics statistics, int orEvaluationMultiplier) {
            this(statistics, orEvaluationMultiplier, Sets.newHashSet());
        }

        private EstimationContext(Statistics statistics, int orEvaluationMultiplier, Set<Slot> keyColumns) {
            this.statistics = statistics;
            this.orEvaluationMultiplier = orEvaluationMultiplier;
            this.keyColumns = keyColumns;
        }

        public void addKeyIfSlot(Expression expr) {
            if (expr instanceof Slot) {
                keyColumns.add((Slot) expr);
            }
        }

        public boolean isKeySlot(Expression expr) {
            if (expr instanceof Slot) {
                return keyColumns.contains((Slot) expr);
            }
            return false;
        }
    }

    private Statistics estimateColumnEqualToColumn(Expression leftExpr, ColumnStatistic leftStats,
            Expression rightExpr, ColumnStatistic rightStats, boolean keepNull, EstimationContext context) {
        ColumnStatisticBuilder intersectBuilder = new ColumnStatisticBuilder(leftStats);
        StatisticRange leftRange = StatisticRange.from(leftStats, leftExpr.getDataType());
        StatisticRange rightRange = StatisticRange.from(rightStats, rightExpr.getDataType());
        StatisticRange intersect = leftRange.intersect(rightRange);
        intersectBuilder.setMinValue(intersect.getLow());
        intersectBuilder.setMaxValue(intersect.getHigh());

        if (leftExpr.getDataType() instanceof RangeScalable && rightExpr.getDataType() instanceof RangeScalable
                && !leftStats.isMinMaxInvalid() && !rightStats.isMinMaxInvalid()) {
            intersectBuilder.setNdv(intersect.getDistinctValues());
        } else {
            // intersect ndv uses min ndv but selectivity computing use the max
            intersectBuilder.setNdv(Math.min(leftStats.ndv, rightStats.ndv));
        }
        double numNull = keepNull ? Math.min(leftStats.numNulls, rightStats.numNulls) : 0;
        intersectBuilder.setNumNulls(numNull);

        // TODO: consider notNullSelectivity
        //double origRowCount = context.statistics.getRowCount();
        double leftNotNullSel = 1.0; //Statistics.getValidSelectivity(1 - (leftStats.numNulls / origRowCount));
        double rightNotNullSel = 1.0; //Statistics.getValidSelectivity(1 - (rightStats.numNulls / origRowCount));
        double notNullSel = 1 / StatsMathUtil.nonZeroDivisor(Math.max(leftStats.ndv, rightStats.ndv))
                * (keepNull ? 1 : leftNotNullSel * rightNotNullSel);

        Statistics updatedStatistics = context.statistics.withSel(notNullSel, numNull);
        updatedStatistics.rescaleNumNulls(context.statistics.getRowCount());
        // update hot values
        if (leftStats.getHotValues() != null && rightStats.getHotValues() != null) {
            Map<Literal, Float> newHotValues = Maps.newHashMap();
            for (Literal literal : leftStats.getHotValues().keySet()) {
                if (rightStats.getHotValues().containsKey(literal)) {
                    newHotValues.put(literal, Math.min(leftStats.getHotValues().get(literal),
                            rightStats.getHotValues().get(literal)));
                }
            }
            if (newHotValues.isEmpty()) {
                intersectBuilder.setHotValues(null);
            } else {
                intersectBuilder.setHotValues(newHotValues);
            }
        }
        ColumnStatistic newLeftStatistics = intersectBuilder
                .setAvgSizeByte(leftStats.avgSizeByte).build();
        ColumnStatistic newRightStatistics = intersectBuilder
                .setAvgSizeByte(rightStats.avgSizeByte).build();
        updatedStatistics.addColumnStats(leftExpr, newLeftStatistics);
        updatedStatistics.addColumnStats(rightExpr, newRightStatistics);

        context.addKeyIfSlot(leftExpr);
        context.addKeyIfSlot(rightExpr);
        return updatedStatistics;
    }

    private Statistics estimateColumnLessThanColumn(Expression leftExpr, ColumnStatistic leftStats,
            Expression rightExpr, ColumnStatistic rightStats, EstimationContext context) {
        StatisticRange leftRange = StatisticRange.from(leftStats, leftExpr.getDataType());
        StatisticRange rightRange = StatisticRange.from(rightStats, rightExpr.getDataType());
        StatisticRange intersect = leftRange.intersect(rightRange);

        if (leftExpr.getDataType() instanceof RangeScalable && rightExpr.getDataType() instanceof RangeScalable
                    && !leftStats.isMinMaxInvalid() && !rightStats.isMinMaxInvalid()) {
            // TODO: use intersect interface to refine this to avoid this kind of left-dominating style
            Statistics statistics;
            // Left always less than Right
            if (leftRange.getHigh() < rightRange.getLow()) {
                statistics = context.statistics.withRowCount(Math.min(
                        context.statistics.getRowCount() - leftStats.numNulls,
                        context.statistics.getRowCount() - rightStats.numNulls));
                statistics.rescaleNumNulls(context.statistics.getRowCount());
                statistics.addColumnStats(leftExpr, new ColumnStatisticBuilder(leftStats).setNumNulls(0.0).build());
                statistics.addColumnStats(rightExpr, new ColumnStatisticBuilder(rightStats).setNumNulls(0.0).build());
                context.addKeyIfSlot(leftExpr);
                context.addKeyIfSlot(rightExpr);
                return statistics;
            }

            double leftOverlapPercent = leftRange.overlapPercentWith(rightRange);

            if (leftOverlapPercent == 0.0) {
                // Left always greater than right
                return context.statistics.withRowCount(0.0);
            }
            StatisticRange leftAlwaysLessThanRightRange = new StatisticRange(leftStats.minValue, leftStats.minExpr,
                    rightStats.minValue, rightStats.minExpr, Double.NaN, leftExpr.getDataType());
            double leftAlwaysLessThanRightPercent = 0;
            if (leftRange.getLow() < rightRange.getLow()) {
                leftAlwaysLessThanRightPercent = leftRange.overlapPercentWith(leftAlwaysLessThanRightRange);
            }
            ColumnStatistic leftColumnStatistic = new ColumnStatisticBuilder(leftStats)
                    .setMaxValue(Math.min(leftRange.getHigh(), rightRange.getHigh()))
                    .setMinValue(leftRange.getLow())
                    .setNdv(leftStats.ndv * (leftAlwaysLessThanRightPercent + leftOverlapPercent))
                    .setNumNulls(0)
                    .build();
            double rightOverlappingRangeFraction = rightRange.overlapPercentWith(leftRange);
            double rightAlwaysGreaterRangeFraction = 0;
            if (leftRange.getHigh() < rightRange.getHigh()) {
                rightAlwaysGreaterRangeFraction = rightRange.overlapPercentWith(new StatisticRange(
                        leftRange.getHigh(), leftRange.getHighExpr(),
                        rightRange.getHigh(), rightRange.getHighExpr(),
                        Double.NaN, rightExpr.getDataType()));
            }
            ColumnStatistic rightColumnStatistic = new ColumnStatisticBuilder(rightStats)
                    .setMinValue(Math.max(leftRange.getLow(), rightRange.getLow()))
                    .setMaxValue(rightRange.getHigh())
                    .setNdv(rightStats.ndv * (rightAlwaysGreaterRangeFraction + rightOverlappingRangeFraction))
                    .setNumNulls(0)
                    .build();
            double sel;
            if (leftExpr.getDataType() instanceof RangeScalable) {
                sel = leftAlwaysLessThanRightPercent
                        + leftOverlapPercent * rightOverlappingRangeFraction * DEFAULT_INEQUALITY_COEFFICIENT
                        + leftOverlapPercent * rightAlwaysGreaterRangeFraction;
            } else if (leftOverlapPercent == 1.0) {
                sel = 1.0;
            } else {
                sel = DEFAULT_INEQUALITY_COEFFICIENT;
            }
            context.addKeyIfSlot(leftExpr);
            context.addKeyIfSlot(rightExpr);
            statistics = context.statistics.withSel(sel);
            statistics.rescaleNumNulls(context.statistics.getRowCount());
            return statistics.addColumnStats(leftExpr, leftColumnStatistic)
                    .addColumnStats(rightExpr, rightColumnStatistic);
        } else {
            ColumnStatistic leftColumnStatistic = new ColumnStatisticBuilder(leftStats)
                    .setMaxValue(intersect.getHigh())
                    .setMinValue(intersect.getLow())
                    .setNumNulls(0)
                    .setNdv(Math.max(leftStats.ndv * DEFAULT_INEQUALITY_COEFFICIENT, 1))
                    .build();
            ColumnStatistic rightColumnStatistic = new ColumnStatisticBuilder(rightStats)
                    .setMaxValue(intersect.getHigh())
                    .setMinValue(intersect.getLow())
                    .setNumNulls(0)
                    .setNdv(Math.max(rightStats.ndv * DEFAULT_INEQUALITY_COEFFICIENT, 1))
                    .build();
            context.addKeyIfSlot(leftExpr);
            context.addKeyIfSlot(rightExpr);
            Statistics filteredStatistics = context.statistics.withSel(DEFAULT_INEQUALITY_COEFFICIENT);
            filteredStatistics.rescaleNumNulls(context.statistics.getRowCount());
            return filteredStatistics.addColumnStats(leftExpr, leftColumnStatistic)
                    .addColumnStats(rightExpr, rightColumnStatistic);
        }
    }

    @Override
    public Statistics visitLike(Like like, EstimationContext context) {
        double rowCount = context.statistics.getRowCount() * DEFAULT_LIKE_COMPARISON_SELECTIVITY;
        Statistics likeStatistics = new StatisticsBuilder(context.statistics)
                .setRowCount(rowCount).build();
        likeStatistics.rescaleNumNulls(context.statistics.getRowCount());
        if (like.left() instanceof Slot) {
            ColumnStatistic origin = context.statistics.findColumnStatistics(like.left());
            Preconditions.checkArgument(origin != null,
                    "col stats not found. slot=%s in %s",
                    like.left().toSql(), like.toSql());
            ColumnStatisticBuilder colBuilder = new ColumnStatisticBuilder(origin);
            colBuilder.setNdv(origin.ndv * DEFAULT_LIKE_COMPARISON_SELECTIVITY).setNumNulls(0);
            colBuilder.setHotValues(null);
            likeStatistics.addColumnStats(like.left(), colBuilder.build());
            context.addKeyIfSlot(like.left());
        }
        return likeStatistics;
    }

    private double getNotNullSelectivity(double origNumNulls, double origRowCount, double origNdv, double origSel) {
        if (origNumNulls > origRowCount - origNdv) {
            origNumNulls = origRowCount - origNdv > 0 ? origRowCount - origNdv : 0;
        }
        double notNullSel = origRowCount <= 1.0 ? 1.0 : 1 - Statistics
                .getValidSelectivity(origNumNulls / origRowCount);
        double validSel = origSel * notNullSel;
        return Statistics.getValidSelectivity(validSel);
    }
}
