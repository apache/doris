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

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualPredicate;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.algebra.Join;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.statistics.model.StatisticsBuilder;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Estimate hash join stats.
 * TODO: Update other props in the ColumnStats properly.
 */
public class JoinEstimation {
    private static double DEFAULT_ANTI_JOIN_SELECTIVITY_COEFFICIENT = 0.3;
    private static double UNKNOWN_COL_STATS_FILTER_SEL_LOWER_BOUND = 0.5;
    private static double TRUSTABLE_CONDITION_SELECTIVITY_POW_FACTOR = 2.0;
    private static double UNTRUSTABLE_CONDITION_SELECTIVITY_LINEAR_FACTOR = 0.9;
    private static double TRUSTABLE_UNIQ_THRESHOLD = 0.9;
    private static double OUTER_JOIN_NULL_SUPPLELMENT_RATIO = 0.1;

    private static boolean shouldDecayRemainingUntrustConditions() {
        ConnectContext connectContext = ConnectContext.get();
        return connectContext == null || connectContext.getSessionVariable() == null
                || connectContext.getSessionVariable().isEnableLowConfidenceEqJoinRemainingConditionDecay();
    }

    private static EqualPredicate normalizeEqualPredJoinCondition(EqualPredicate equal, Statistics rightStats) {
        boolean changeOrder = equal.left().getInputSlots().stream()
                .anyMatch(slot -> rightStats.findColumnStatistics(slot) != null);
        if (changeOrder) {
            return equal.commute();
        } else {
            return equal;
        }
    }

    /**
     * Check whether any equal-join predicate has high-confidence column statistics
     * on at least one side, i.e. {@code ndv / rowCount > TRUSTABLE_UNIQ_THRESHOLD (0.9)}.
     *
     * A "trustable" equality means one side of the join key is nearly unique, so the
     * join selectivity estimation is reliable.  This is used by
     * {@code MemoStatsAndCostRecomputer.isTrustJoin()} to score join candidates for
     * the {@code trust_join_count} row-count aggregation policy, and by
     * {@code estimateInnerJoinWithEqualPredicate()} to separate high-confidence
     * equalities from low-confidence ones.
     *
     * Unknown column stats ({@code ColumnStatistic.UNKNOWN}) are rejected before the
     * NDV check because they carry {@code ndv=1} which could falsely pass the ratio
     * test on small tables.
     */
    static boolean hasTrustableEqualCondition(Statistics leftStats, Statistics rightStats, Join join) {
        if (join.getEqualPredicates().isEmpty()) {
            return false;
        }
        double rightStatsRowCount = StatsMathUtil.nonZeroDivisor(rightStats.getRowCount());
        double leftStatsRowCount = StatsMathUtil.nonZeroDivisor(leftStats.getRowCount());
        return join.getEqualPredicates().stream()
                .map(expression -> normalizeEqualPredJoinCondition((EqualPredicate) expression, rightStats))
                .anyMatch(equal -> {
                    ColumnStatistic eqLeftColStats = ExpressionEstimation.estimate(equal.left(), leftStats);
                    ColumnStatistic eqRightColStats = ExpressionEstimation.estimate(equal.right(), rightStats);
                    // Reject unknown column stats: ExpressionEstimation.visitSlotReference()
                    // returns ColumnStatistic.UNKNOWN (ndv=1, isUnKnown=true) when a slot
                    // has no stats.  An unknown column with ndv=1 could satisfy the NDV-ratio
                    // check for small row counts, but the equality should not be treated as
                    // trustable.
                    if (eqLeftColStats.isUnKnown || eqRightColStats.isUnKnown) {
                        return false;
                    }
                    return eqRightColStats.ndv / rightStatsRowCount > TRUSTABLE_UNIQ_THRESHOLD
                            || eqLeftColStats.ndv / leftStatsRowCount > TRUSTABLE_UNIQ_THRESHOLD;
                });
    }

    private static boolean joinConditionContainsUnknownColumnStats(Statistics leftStats,
            Statistics rightStats, Join join) {
        return join.getEqualPredicates().stream()
                .anyMatch(predicate -> equalityHasUnknownInputStats(leftStats, rightStats, predicate));
    }

    private static boolean equalityHasUnknownInputStats(Statistics leftStats, Statistics rightStats,
            EqualPredicate predicate) {
        for (Slot slot : predicate.getInputSlots()) {
            ColumnStatistic columnStats = leftStats.findColumnStatistics(slot);
            if (columnStats == null) {
                columnStats = rightStats.findColumnStatistics(slot);
            }
            if (columnStats == null || columnStats.isUnKnown) {
                return true;
            }
        }
        return false;
    }

    private static Optional<Statistics> estimateInnerJoinWithEqualPredicate(Statistics leftStats,
            Statistics rightStats, List<EqualPredicate> equalPredicates, boolean allowPartialStats) {
        List<Double> unTrustEqualRatio = Lists.newArrayList();
        List<EqualPredicate> trustableConditions = Lists.newArrayList();
        boolean leftBigger = leftStats.getRowCount() > rightStats.getRowCount();
        double rightStatsRowCount = StatsMathUtil.nonZeroDivisor(rightStats.getRowCount());
        double leftStatsRowCount = StatsMathUtil.nonZeroDivisor(leftStats.getRowCount());
        for (EqualPredicate predicate : equalPredicates) {
            // With no evidence of additional filtering, treat the unknown equality as correlated.
            if (equalityHasUnknownInputStats(leftStats, rightStats, predicate)) {
                if (!allowPartialStats) {
                    return Optional.empty();
                }
                continue;
            }
            EqualPredicate equal = normalizeEqualPredJoinCondition(predicate, rightStats);
            ColumnStatistic eqLeftColStats = ExpressionEstimation.estimate(equal.left(), leftStats);
            ColumnStatistic eqRightColStats = ExpressionEstimation.estimate(equal.right(), rightStats);
            if (eqLeftColStats.isUnKnown || eqRightColStats.isUnKnown) {
                if (!allowPartialStats) {
                    return Optional.empty();
                }
                continue;
            }
            // A nearly unique key provides a high-confidence equality estimate.
            if (eqRightColStats.ndv / rightStatsRowCount > TRUSTABLE_UNIQ_THRESHOLD
                    || eqLeftColStats.ndv / leftStatsRowCount > TRUSTABLE_UNIQ_THRESHOLD) {
                trustableConditions.add(equal);
            } else {
                double rightNdv = StatsMathUtil.nonZeroDivisor(eqRightColStats.ndv);
                double leftNdv = StatsMathUtil.nonZeroDivisor(eqLeftColStats.ndv);
                double commonNdv = Math.min(eqLeftColStats.ndv, eqRightColStats.ndv);
                unTrustEqualRatio.add(leftBigger
                        ? (rightStatsRowCount / rightNdv) * commonNdv / leftNdv
                        : (leftStatsRowCount / leftNdv) * commonNdv / rightNdv);
            }
        }
        if (trustableConditions.isEmpty() && unTrustEqualRatio.isEmpty()) {
            return Optional.empty();
        }

        Statistics crossJoinStats = new StatisticsBuilder()
                .setRowCount(Math.max(1, leftStats.getRowCount()) * Math.max(1, rightStats.getRowCount()))
                .putColumnStatistics(leftStats.columnStatistics())
                .putColumnStatistics(rightStats.columnStatistics())
                .build();

        double outputRowCount;
        if (!trustableConditions.isEmpty()) {
            // TODO: strict pk-fk can use one-side stats instead of crossJoinStats
            // in estimateJoinConditionSel, to get more accurate estimation.
            List<Double> joinConditionSels = trustableConditions.stream()
                    .map(expression -> estimateJoinConditionSel(crossJoinStats, expression))
                    .sorted()
                    .collect(Collectors.toList());

            double sel = 1.0;
            double denominator = 1.0;
            for (Double joinConditionSel : joinConditionSels) {
                sel *= Math.pow(joinConditionSel, 1 / denominator);
                denominator *= TRUSTABLE_CONDITION_SELECTIVITY_POW_FACTOR;
            }
            outputRowCount = Math.max(1, crossJoinStats.getRowCount() * sel);
            outputRowCount = outputRowCount * Math.pow(UNTRUSTABLE_CONDITION_SELECTIVITY_LINEAR_FACTOR,
                    unTrustEqualRatio.size());
        } else {
            outputRowCount = Math.max(leftStats.getRowCount(), rightStats.getRowCount());
            outputRowCount = Math.max(1, outputRowCount * Collections.min(unTrustEqualRatio));
            if (shouldDecayRemainingUntrustConditions()) {
                outputRowCount = Math.max(1, outputRowCount * Math.pow(
                        UNTRUSTABLE_CONDITION_SELECTIVITY_LINEAR_FACTOR, unTrustEqualRatio.size() - 1));
            }
        }
        return Optional.of(crossJoinStats.withRowCountAndEnforceValid(outputRowCount));
    }

    private static Statistics estimateInnerJoinWithoutEqualPredicate(Statistics leftStats,
            Statistics rightStats, Join join) {
        if (joinConditionContainsUnknownColumnStats(leftStats, rightStats, join)) {
            double rowCount = (leftStats.getRowCount() + rightStats.getRowCount());
            // We do more like the nested loop join with one rows than inner join
            if (leftStats.getRowCount() == 1 || rightStats.getRowCount() == 1) {
                rowCount *= 0.99;
            } else {
                rowCount *= 1.01;
            }
            rowCount = Math.max(1, rowCount);
            return new StatisticsBuilder()
                    .setRowCount(rowCount)
                    .putColumnStatistics(leftStats.columnStatistics())
                    .putColumnStatistics(rightStats.columnStatistics())
                    .build();
        }
        return new StatisticsBuilder()
                .setRowCount(Math.max(1, leftStats.getRowCount() * rightStats.getRowCount()))
                .putColumnStatistics(leftStats.columnStatistics())
                .putColumnStatistics(rightStats.columnStatistics())
                .build();
    }

    private static double computeSelectivityForBuildSideWhenColStatsUnknown(Statistics buildStats, Join join) {
        double sel = 1.0;
        for (Expression cond : join.getEqualPredicates()) {
            if (cond instanceof EqualTo) {
                EqualTo equal = (EqualTo) cond;
                if (equal.left() instanceof Slot && equal.right() instanceof Slot) {
                    ColumnStatistic buildColStats = buildStats.findColumnStatistics(equal.left());
                    if (buildColStats == null) {
                        buildColStats = buildStats.findColumnStatistics(equal.right());
                    }
                    if (buildColStats != null) {
                        if (buildColStats.count == 0) {
                            sel = 1;
                        } else {
                            double buildSel = Math.min(buildStats.getRowCount() / buildColStats.count, 1.0);
                            buildSel = Math.max(buildSel, UNKNOWN_COL_STATS_FILTER_SEL_LOWER_BOUND);
                            sel = Math.min(sel, buildSel);
                        }
                    }
                }
            }
        }
        return sel;
    }

    private static Statistics estimateInnerJoin(Statistics leftStats, Statistics rightStats, Join join,
            double expansion) {
        List<EqualPredicate> equalPredicates = join.getEqualPredicates();
        Statistics innerJoinStats;
        if (equalPredicates.isEmpty()) {
            innerJoinStats = estimateInnerJoinWithoutEqualPredicate(leftStats, rightStats, join);
        } else {
            // Preserve the special join estimators' all-or-nothing fallback.
            JoinType joinType = join.getJoinType();
            boolean allowPartialStats = joinType.isInnerJoin() || joinType.isOuterJoin();
            Optional<Statistics> estimate = estimateInnerJoinWithEqualPredicate(
                    leftStats, rightStats, equalPredicates, allowPartialStats);
            if (estimate.isEmpty()) {
                return estimateJoinWithUnknownEqualities(leftStats, rightStats);
            }
            innerJoinStats = estimate.get();
        }

        if (expansion != 1.0) {
            // the factor is the fan out of the equality conditions: scale their estimate before the
            // residual conditions (which keep their own selectivity) are applied
            innerJoinStats = new StatisticsBuilder(innerJoinStats)
                    .setRowCount(Math.max(1.0, innerJoinStats.getRowCount() * expansion))
                    .build();
        }
        if (!join.getOtherJoinConjuncts().isEmpty()) {
            FilterEstimation filterEstimation = new FilterEstimation();
            innerJoinStats = filterEstimation.estimate(
                    ExpressionUtils.and(join.getOtherJoinConjuncts()), innerJoinStats);
            if (innerJoinStats.getRowCount() <= 0) {
                innerJoinStats = new StatisticsBuilder(innerJoinStats).setRowCount(1).build();
            }
        }
        return innerJoinStats;
    }

    private static Statistics estimateJoinWithUnknownEqualities(Statistics leftStats, Statistics rightStats) {
        return new StatisticsBuilder()
                .setRowCount(Math.max(1, Math.max(leftStats.getRowCount(), rightStats.getRowCount())))
                .putColumnStatistics(leftStats.columnStatistics())
                .putColumnStatistics(rightStats.columnStatistics())
                .build();
    }

    private static double estimateJoinConditionSel(Statistics crossJoinStats, Expression joinCond) {
        Statistics statistics = new FilterEstimation().estimate(joinCond, crossJoinStats);
        return statistics.getRowCount() / crossJoinStats.getRowCount();
    }

    private static double estimateSemiOrAntiRowCountBySlotsEqual(Statistics leftStats,
            Statistics rightStats, Join join, EqualPredicate equalTo) {
        Expression eqLeft = equalTo.left();
        Expression eqRight = equalTo.right();
        ColumnStatistic probColStats = leftStats.findColumnStatistics(eqLeft);
        ColumnStatistic buildColStats;
        if (probColStats == null) {
            probColStats = leftStats.findColumnStatistics(eqRight);
            buildColStats = rightStats.findColumnStatistics(eqLeft);
        } else {
            buildColStats = rightStats.findColumnStatistics(eqRight);
        }
        if (probColStats == null || buildColStats == null) {
            return Double.POSITIVE_INFINITY;
        }

        double rowCount;
        if (join.getJoinType().isLeftSemiOrAntiJoin()) {
            double semiRowCount = StatsMathUtil.divide(leftStats.getRowCount() * buildColStats.ndv,
                    buildColStats.getOriginalNdv());
            if (join.getJoinType().isSemiJoin()) {
                rowCount = semiRowCount;
            } else {
                rowCount = Math.max(leftStats.getRowCount() - semiRowCount,
                        leftStats.getRowCount() * DEFAULT_ANTI_JOIN_SELECTIVITY_COEFFICIENT);
            }
        } else {
            //right semi or anti
            double semiRowCount = StatsMathUtil.divide(rightStats.getRowCount() * probColStats.ndv,
                    probColStats.getOriginalNdv());
            if (join.getJoinType().isSemiJoin()) {
                rowCount = semiRowCount;
            } else {
                rowCount = Math.max(rightStats.getRowCount() - semiRowCount,
                        rightStats.getRowCount() * DEFAULT_ANTI_JOIN_SELECTIVITY_COEFFICIENT);
            }
        }
        return Math.max(1, rowCount);
    }

    private static Statistics estimateSemiOrAnti(Statistics leftStats, Statistics rightStats,
            Statistics innerJoinStats, Join join) {
        if (joinConditionContainsUnknownColumnStats(leftStats, rightStats, join) || join.isMarkJoin()) {
            double sel = join.isMarkJoin() ? 1.0 : computeSelectivityForBuildSideWhenColStatsUnknown(rightStats, join);
            Statistics result;
            if (join.getJoinType().isLeftSemiOrAntiJoin()) {
                result = new StatisticsBuilder().setRowCount(leftStats.getRowCount() * sel)
                        .putColumnStatistics(leftStats.columnStatistics())
                        .putColumnStatistics(rightStats.columnStatistics())
                        .build();
            } else {
                //right semi or anti
                result = new StatisticsBuilder().setRowCount(rightStats.getRowCount() * sel)
                        .putColumnStatistics(leftStats.columnStatistics())
                        .putColumnStatistics(rightStats.columnStatistics())
                        .build();
            }
            result.enforceValid();
            return result;
        }
        double rowCount = Double.POSITIVE_INFINITY;
        for (Expression conjunct : join.getEqualPredicates()) {
            double eqRowCount = estimateSemiOrAntiRowCountBySlotsEqual(leftStats, rightStats,
                    join, (EqualPredicate) conjunct);
            if (rowCount > eqRowCount) {
                rowCount = eqRowCount;
            }
        }
        if (Double.isInfinite(rowCount)) {
            //slotsEqual estimation failed, fall back to original algorithm
            double baseRowCount =
                    join.getJoinType().isLeftSemiOrAntiJoin() ? leftStats.getRowCount() : rightStats.getRowCount();
            rowCount = Math.min(innerJoinStats.getRowCount(), baseRowCount);
            return innerJoinStats.withRowCountAndEnforceValid(rowCount);
        } else {
            // TODO: tuning the new semi/anti estimation method
            /*double crossRowCount = Math.max(1, leftStats.getRowCount()) * Math.max(1, rightStats.getRowCount());
            double selectivity = innerJoinStats.getRowCount() / crossRowCount;
            selectivity = Statistics.getValidSelectivity(selectivity);
            double outputRowCount;
            StatisticsBuilder builder;

            if (join.getJoinType().isLeftSemiOrAntiJoin()) {
                outputRowCount = leftStats.getRowCount();
                builder = new StatisticsBuilder(leftStats);
            } else {
                outputRowCount = rightStats.getRowCount();
                builder = new StatisticsBuilder(rightStats);
            }
            if (join.getJoinType().isLeftSemiJoin() || join.getJoinType().isRightSemiJoin()) {
                outputRowCount *= selectivity;
            } else {
                outputRowCount *= 1 - selectivity;
                if (join.getJoinType().isLeftAntiJoin() && rightStats.getRowCount() < 1) {
                    outputRowCount = leftStats.getRowCount();
                } else if (join.getJoinType().isRightAntiJoin() && leftStats.getRowCount() < 1) {
                    outputRowCount = rightStats.getRowCount();
                } else {
                    outputRowCount = StatsMathUtil.normalizeRowCountOrNdv(outputRowCount);
                }
            }
            builder.setRowCount(outputRowCount);
            Statistics outputStats = builder.build();
            outputStats.enforceValid();
            return outputStats;*/
            StatisticsBuilder builder;
            if (join.getJoinType().isLeftSemiOrAntiJoin()) {
                builder = new StatisticsBuilder(leftStats);
                builder.setRowCount(rowCount);
            } else {
                //right semi or anti
                builder = new StatisticsBuilder(rightStats);
                builder.setRowCount(rowCount);
            }
            Statistics outputStats = builder.build();
            outputStats.enforceValid();
            return outputStats;
        }
    }

    private static Statistics estimateAsofInnerJoin(Statistics leftStats, Statistics rightStats,
                                                 Statistics innerJoinStats, Join join) {
        if (joinConditionContainsUnknownColumnStats(leftStats, rightStats, join)) {
            double sel = computeSelectivityForBuildSideWhenColStatsUnknown(rightStats, join);
            Statistics result;
            if (join.getJoinType().isAsofLeftInnerJoin()) {
                result = new StatisticsBuilder().setRowCount(leftStats.getRowCount() * sel)
                        .putColumnStatistics(leftStats.columnStatistics())
                        .putColumnStatistics(rightStats.columnStatistics())
                        .build();
            } else {
                //asof right inner join
                result = new StatisticsBuilder().setRowCount(rightStats.getRowCount() * sel)
                        .putColumnStatistics(leftStats.columnStatistics())
                        .putColumnStatistics(rightStats.columnStatistics())
                        .build();
            }
            result.enforceValid();
            return result;
        }
        double rowCount = Double.POSITIVE_INFINITY;
        for (Expression conjunct : join.getEqualPredicates()) {
            double eqRowCount = estimateAsofInnerJoinCountBySlotsEqual(leftStats, rightStats,
                    join, (EqualPredicate) conjunct);
            if (rowCount > eqRowCount) {
                rowCount = eqRowCount;
            }
        }
        if (Double.isInfinite(rowCount)) {
            //slotsEqual estimation failed, fall back to original algorithm
            double baseRowCount =
                    join.getJoinType().isAsofLeftInnerJoin() ? leftStats.getRowCount() : rightStats.getRowCount();
            rowCount = Math.min(innerJoinStats.getRowCount(), baseRowCount);
            return innerJoinStats.withRowCountAndEnforceValid(rowCount);
        } else {
            StatisticsBuilder builder;
            if (join.getJoinType().isAsofLeftInnerJoin()) {
                builder = new StatisticsBuilder(leftStats);
            } else {
                //asof right inner join
                builder = new StatisticsBuilder(rightStats);
            }
            builder.setRowCount(rowCount);
            Statistics outputStats = builder.build();
            outputStats.enforceValid();
            return outputStats;
        }
    }

    private static double estimateAsofInnerJoinCountBySlotsEqual(Statistics leftStats,
            Statistics rightStats, Join join, EqualPredicate equalTo) {
        Expression eqLeft = equalTo.left();
        Expression eqRight = equalTo.right();
        ColumnStatistic probColStats = leftStats.findColumnStatistics(eqLeft);
        ColumnStatistic buildColStats;
        if (probColStats == null) {
            probColStats = leftStats.findColumnStatistics(eqRight);
            buildColStats = rightStats.findColumnStatistics(eqLeft);
        } else {
            buildColStats = rightStats.findColumnStatistics(eqRight);
        }
        if (probColStats == null || buildColStats == null) {
            return Double.POSITIVE_INFINITY;
        }

        double rowCount;
        if (join.getJoinType().isAsofLeftInnerJoin()) {
            rowCount = StatsMathUtil.divide(leftStats.getRowCount() * buildColStats.ndv,
                    buildColStats.getOriginalNdv());
        } else {
            // asof right inner join
            rowCount = StatsMathUtil.divide(rightStats.getRowCount() * probColStats.ndv,
                    probColStats.getOriginalNdv());
        }
        return Math.max(1, rowCount);
    }

    /**
     * outer join generates nulls.
     * for example, T1 left outer join T2,
     * in join results, columns from T2 contain nulls.
     * we estimate the numNulls as max(T1.row - inner_join_rows,  T1.row * 0.1)
     */
    private static void updateNumNullsForOuterJoin(Statistics crossJoinStats, Statistics innerJoinStats,
            Statistics probeStats, Statistics buildStats, double estJoinRowCount) {
        for (Map.Entry<Expression, ColumnStatistic> entry : buildStats.columnStatistics().entrySet()) {
            double numNulls = Math.max(probeStats.getRowCount() - innerJoinStats.getRowCount(),
                    probeStats.getRowCount() * OUTER_JOIN_NULL_SUPPLELMENT_RATIO);
            if (!entry.getValue().isUnKnown()) {
                if (entry.getValue().numNulls > 0) {
                    numNulls += entry.getValue().numNulls / buildStats.getRowCount() * estJoinRowCount;
                    numNulls = Math.max(1, numNulls);
                }
                ColumnStatistic colStats = new ColumnStatisticBuilder(entry.getValue())
                        .setNumNulls(numNulls)
                        .build();
                crossJoinStats.addColumnStats(entry.getKey(), colStats);
            }
        }
    }

    /**
     * estimate join
     */
    public static Statistics estimate(Statistics leftStats, Statistics rightStats, Join join) {
        return estimate(leftStats, rightStats, join, 1.0);
    }

    /**
     * The estimate of a join with an injected expansion factor: the factor scales the <b>equality</b>
     * estimate, and the non equality conditions are applied on the scaled result, so a factor registered
     * for an equality pair keeps its meaning when the query adds a residual predicate.
     */
    public static Statistics estimate(Statistics leftStats, Statistics rightStats, Join join,
            double expansion) {
        JoinType joinType = join.getJoinType();
        Statistics crossJoinStats = new StatisticsBuilder()
                .setRowCount(Math.max(1, leftStats.getRowCount()) * Math.max(1, rightStats.getRowCount()))
                .putColumnStatistics(leftStats.columnStatistics())
                .putColumnStatistics(rightStats.columnStatistics())
                .build();
        Statistics innerJoinStats = estimateInnerJoin(leftStats, rightStats, join, expansion);
        if (joinType.isSemiOrAntiJoin()) {
            Statistics outputStats = estimateSemiOrAnti(leftStats, rightStats, innerJoinStats, join);
            if (joinType.isSemiJoin() && !join.isMarkJoin()) {
                updateSemiJoinColumnStatistics(outputStats, leftStats, rightStats, join);
            }
            return outputStats;
        } else if (joinType == JoinType.INNER_JOIN) {
            updateJoinConditionColumnStatistics(innerJoinStats, join);
            return innerJoinStats;
        } else if (joinType == JoinType.LEFT_OUTER_JOIN) {
            double rowCount = Math.max(leftStats.getRowCount(), innerJoinStats.getRowCount());
            updateNumNullsForOuterJoin(crossJoinStats, innerJoinStats, leftStats, rightStats, rowCount);
            updateJoinConditionColumnStatistics(crossJoinStats, join);
            return crossJoinStats.withRowCountAndEnforceValid(rowCount);
        } else if (joinType == JoinType.RIGHT_OUTER_JOIN) {
            double rowCount = Math.max(rightStats.getRowCount(), innerJoinStats.getRowCount());
            updateNumNullsForOuterJoin(crossJoinStats, innerJoinStats, rightStats, leftStats, rowCount);
            updateJoinConditionColumnStatistics(crossJoinStats, join);
            return crossJoinStats.withRowCountAndEnforceValid(rowCount);
        } else if (joinType == JoinType.FULL_OUTER_JOIN) {
            double rowCount = Math.max(leftStats.getRowCount(), innerJoinStats.getRowCount());
            rowCount = Math.max(rightStats.getRowCount(), rowCount);
            updateNumNullsForOuterJoin(crossJoinStats, innerJoinStats, leftStats, rightStats, rowCount);
            updateNumNullsForOuterJoin(crossJoinStats, innerJoinStats, rightStats, leftStats, rowCount);
            updateJoinConditionColumnStatistics(crossJoinStats, join);
            return crossJoinStats.withRowCountAndEnforceValid(rowCount);
        } else if (joinType == JoinType.ASOF_LEFT_OUTER_JOIN) {
            double rowCount = Math.max(leftStats.getRowCount(), 1);
            updateNumNullsForOuterJoin(crossJoinStats, innerJoinStats, leftStats, rightStats, rowCount);
            updateJoinConditionColumnStatistics(crossJoinStats, join);
            return crossJoinStats.withRowCountAndEnforceValid(rowCount);
        } else if (joinType == JoinType.ASOF_RIGHT_OUTER_JOIN) {
            double rowCount = Math.max(rightStats.getRowCount(), 1);
            updateNumNullsForOuterJoin(crossJoinStats, innerJoinStats, rightStats, leftStats, rowCount);
            updateJoinConditionColumnStatistics(crossJoinStats, join);
            return crossJoinStats.withRowCountAndEnforceValid(rowCount);
        } else if (joinType.isAsofInnerJoin()) {
            Statistics outputStats = estimateAsofInnerJoin(leftStats, rightStats, innerJoinStats, join);
            updateJoinConditionColumnStatistics(outputStats, join);
            return outputStats;
        } else if (joinType == JoinType.CROSS_JOIN) {
            updateJoinConditionColumnStatistics(crossJoinStats, join);
            return crossJoinStats;
        }
        throw new AnalysisException("join type not supported: " + join.getJoinType());
    }

    private static void updateSemiJoinColumnStatistics(Statistics outputStats, Statistics leftStats,
            Statistics rightStats, Join join) {
        boolean keepLeft = join.getJoinType().isLeftSemiJoin();
        Statistics matchingStats = keepLeft ? rightStats : leftStats;
        for (EqualPredicate condition : join.getEqualPredicates()) {
            EqualPredicate equal = normalizeEqualPredJoinCondition(condition, rightStats);
            Expression retainedKey = keepLeft ? equal.left() : equal.right();
            Expression matchingKey = keepLeft ? equal.right() : equal.left();
            // A lossy cast can match multiple retained values with one value on the other side.
            if (!(retainedKey instanceof SlotReference) || !(matchingKey instanceof SlotReference)) {
                continue;
            }
            ColumnStatistic retained = ExpressionEstimation.estimate(retainedKey, outputStats);
            ColumnStatistic matching = ExpressionEstimation.estimate(matchingKey, matchingStats);
            if (!retained.isUnKnown && !matching.isUnKnown && matching.ndv < retained.ndv) {
                outputStats.addColumnStats(retainedKey, new ColumnStatisticBuilder(retained)
                        .setNdv(matching.ndv).build());
            }
        }
    }

    /**
     * update join condition columns' ColumnStatistics, based on different join type.
     */
    private static void updateJoinConditionColumnStatistics(Statistics inputStats, Join join) {
        Map<Expression, ColumnStatistic> updatedCols = new HashMap<>();
        JoinType joinType = join.getJoinType();
        for (Expression expr : join.getEqualPredicates()) {
            EqualPredicate equalTo = (EqualPredicate) expr;
            ColumnStatistic leftColStats = ExpressionEstimation.estimate(equalTo.left(), inputStats);
            ColumnStatistic rightColStats = ExpressionEstimation.estimate(equalTo.right(), inputStats);
            Expression eqLeft = equalTo.left();
            if (eqLeft instanceof Cast) {
                eqLeft = eqLeft.child(0);
            }
            Expression eqRight = equalTo.right();
            if (eqRight instanceof Cast) {
                eqRight = eqRight.child(0);
            }
            if (joinType.isInnerJoin() || joinType.isAsofInnerJoin()) {
                ColumnStatisticBuilder builder = new ColumnStatisticBuilder(leftColStats);
                builder.setNdv(Math.min(leftColStats.ndv, rightColStats.ndv));
                // update hot values
                if (leftColStats.getHotValues() != null && rightColStats.getHotValues() != null) {
                    Map<Literal, Float> newHotValues = Maps.newHashMap();
                    for (Literal literal : leftColStats.getHotValues().keySet()) {
                        if (rightColStats.getHotValues().containsKey(literal)) {
                            newHotValues.put(literal, Math.min(leftColStats.getHotValues().get(literal),
                                    rightColStats.getHotValues().get(literal)));
                        }
                    }
                    if (newHotValues.isEmpty()) {
                        builder.setHotValues(null);
                    } else {
                        builder.setHotValues(newHotValues);
                    }
                }
                updatedCols.put(eqLeft, builder.build());
                updatedCols.put(eqRight, builder.build());
            } else if (joinType.isLeftOuterJoin() || joinType.isAsofLeftOuterJoin()) {
                ColumnStatisticBuilder rightBuilder = new ColumnStatisticBuilder(rightColStats);
                rightBuilder.setNdv(Math.min(leftColStats.ndv, rightColStats.ndv));
                // update hot values
                if (leftColStats.getHotValues() != null && rightColStats.getHotValues() != null) {
                    Map<Literal, Float> newHotValues = Maps.newHashMap();
                    for (Literal literal : leftColStats.getHotValues().keySet()) {
                        if (rightColStats.getHotValues().containsKey(literal)) {
                            newHotValues.put(literal, Math.min(leftColStats.getHotValues().get(literal),
                                    rightColStats.getHotValues().get(literal)));
                        }
                    }
                    if (newHotValues.isEmpty()) {
                        rightBuilder.setHotValues(null);
                    } else {
                        rightBuilder.setHotValues(newHotValues);
                    }
                }
                updatedCols.put(eqRight, rightBuilder.build());
            } else if (joinType.isRightOuterJoin() || joinType.isAsofRightOuterJoin()) {
                ColumnStatisticBuilder leftBuilder = new ColumnStatisticBuilder(leftColStats);
                leftBuilder.setNdv(Math.min(leftColStats.ndv, rightColStats.ndv));
                // update hot values
                if (leftColStats.getHotValues() != null && rightColStats.getHotValues() != null) {
                    Map<Literal, Float> newHotValues = Maps.newHashMap();
                    for (Literal literal : rightColStats.getHotValues().keySet()) {
                        if (leftColStats.getHotValues().containsKey(literal)) {
                            newHotValues.put(literal, Math.min(leftColStats.getHotValues().get(literal),
                                    rightColStats.getHotValues().get(literal)));
                        }
                    }
                    if (newHotValues.isEmpty()) {
                        leftBuilder.setHotValues(null);
                    } else {
                        leftBuilder.setHotValues(newHotValues);
                    }
                }
                updatedCols.put(eqLeft, leftBuilder.build());
            } else if (joinType.isFullOuterJoin() || joinType.isCrossJoin()) {
                // ignore
            }

        }
        updatedCols.entrySet().stream().forEach(
                entry -> inputStats.addColumnStats(entry.getKey(), entry.getValue())
        );
    }

}
