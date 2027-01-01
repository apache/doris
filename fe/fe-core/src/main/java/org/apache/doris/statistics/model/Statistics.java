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

package org.apache.doris.statistics.model;

import org.apache.doris.catalog.Column;
import org.apache.doris.nereids.stats.StatsMathUtil;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.types.coercion.CharacterType;

import java.text.DecimalFormat;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

public class Statistics {
    private static final int K_BYTES = 1024;

    private final double rowCount;

    private final Map<Expression, ColumnStatistic> expressionToColumnStats;
    private final int widthInJoinCluster;

    // the byte size of one tuple
    private double tupleSize;

    private double deltaRowCount = 0.0;

    private long actualRowCount = -1L;
    private boolean isFromHbo = false;
    private boolean unknownSnapshotRowCount;
    // Logical guarantees alone do not imply that this estimate used the pruned population.
    private boolean partitionPredicatesApplied;

    public boolean hasUnknownSnapshotRowCount() {
        return unknownSnapshotRowCount;
    }

    public void markUnknownSnapshotRowCount() {
        unknownSnapshotRowCount = true;
    }

    public boolean arePartitionPredicatesApplied() {
        return partitionPredicatesApplied;
    }

    public void setPartitionPredicatesApplied(boolean applied) {
        partitionPredicatesApplied = applied;
    }

    public Statistics(Statistics another) {
        this.rowCount = another.rowCount;
        this.widthInJoinCluster = another.widthInJoinCluster;
        this.expressionToColumnStats = new HashMap<>(another.expressionToColumnStats);
        this.tupleSize = another.tupleSize;
        this.deltaRowCount = another.getDeltaRowCount();
        this.isFromHbo = another.isFromHbo;
        this.unknownSnapshotRowCount = another.unknownSnapshotRowCount;
        this.partitionPredicatesApplied = another.partitionPredicatesApplied;
    }

    public Statistics(double rowCount, int widthInJoinCluster,
            Map<Expression, ColumnStatistic> expressionToColumnStats, double deltaRowCount, boolean isFromHbo) {
        this(rowCount, widthInJoinCluster, expressionToColumnStats, deltaRowCount, isFromHbo, false);
    }

    Statistics(double rowCount, int widthInJoinCluster, Map<Expression, ColumnStatistic> expressionToColumnStats,
            double deltaRowCount, boolean isFromHbo, boolean unknownSnapshotRowCount) {
        this.unknownSnapshotRowCount = unknownSnapshotRowCount;
        this.rowCount = rowCount;
        this.widthInJoinCluster = widthInJoinCluster;
        this.expressionToColumnStats = expressionToColumnStats;
        this.deltaRowCount = deltaRowCount;
        this.isFromHbo = isFromHbo;
    }

    public Statistics(double rowCount, Map<Expression, ColumnStatistic> expressionToColumnStats) {
        this(rowCount, 1, expressionToColumnStats, 0, false);
    }

    public Statistics(double rowCount, int widthInJoinCluster,
            Map<Expression, ColumnStatistic> expressionToColumnStats) {
        this(rowCount, widthInJoinCluster, expressionToColumnStats, 0, false);
    }

    public ColumnStatistic findColumnStatistics(Expression expression) {
        return expressionToColumnStats.get(expression);
    }

    public Map<Expression, ColumnStatistic> columnStatistics() {
        return expressionToColumnStats;
    }

    public double getRowCount() {
        return rowCount;
    }

    public Statistics withRowCount(double rowCount) {
        return new Statistics(rowCount, widthInJoinCluster, new HashMap<>(expressionToColumnStats),
                0, isFromHbo, unknownSnapshotRowCount);
    }

    public Statistics withExpressionToColumnStats(Map<Expression, ColumnStatistic> expressionToColumnStats) {
        return new Statistics(rowCount, widthInJoinCluster, expressionToColumnStats,
                0, isFromHbo, unknownSnapshotRowCount);
    }

    /**
     * Update by count.
     */
    public Statistics withRowCountAndEnforceValid(double rowCount) {
        Statistics statistics = new Statistics(rowCount, widthInJoinCluster,
                expressionToColumnStats, 0, isFromHbo, unknownSnapshotRowCount);
        statistics.partitionPredicatesApplied = partitionPredicatesApplied;
        statistics.enforceValid();
        return statistics;
    }

    public Statistics withRowCountAndHboFlag(double rowCount) {
        Statistics statistics = withRowCountAndEnforceValid(rowCount);
        statistics.setFromHbo(true);
        return statistics;
    }

    /**
     * Repair the column statistics which are not valid for the current row count: clamp ndv to the row
     * count and numNulls to `rowCount - ndv`. The null proportions are not changed, so this is the method
     * to call after the estimation of an operator or a predicate, where the null counts have already been
     * scaled by the operator or the predicate itself.
     */
    public void enforceValid() {
        for (Entry<Expression, ColumnStatistic> entry : expressionToColumnStats.entrySet()) {
            ColumnStatistic columnStatistic = entry.getValue();
            if (!columnStatistic.isUnKnown() && !checkColumnStatsValid(columnStatistic, rowCount)) {
                entry.setValue(buildValidColumnStatistic(columnStatistic, columnStatistic.numNulls));
            }
        }
    }

    /**
     * Scale the null counts of the columns with `rowCount / inputRowCount`, i.e. with the selectivity of
     * the predicate which produced these statistics, and then repair invalid statistics.
     *
     * <p>A null count which is not scaled together with the row count no longer matches the row count it
     * is combined with, and a following predicate which estimates from the absolute null count produces a
     * wrong result. For example, for `a is null and not b is null`, when both columns have about 4.5%
     * nulls, the base-table null count of `b` is almost equal to the row count left by `a is null`, so
     * the `not b is null` estimation (`rowCount - numNulls`) cancels all the remaining rows.
     */
    public void rescaleNumNulls(double inputRowCount) {
        if (inputRowCount <= 0) {
            enforceValid();
            return;
        }
        double factor = rowCount / inputRowCount;
        for (Entry<Expression, ColumnStatistic> entry : expressionToColumnStats.entrySet()) {
            ColumnStatistic columnStatistic = entry.getValue();
            if (!columnStatistic.isUnKnown() && (!checkColumnStatsValid(columnStatistic, rowCount)
                    || columnStatistic.numNulls != 0)) {
                double numNulls = columnStatistic.numNulls > 0 ? columnStatistic.numNulls * factor : 0;
                entry.setValue(buildValidColumnStatistic(columnStatistic, numNulls));
            }
        }
    }

    private ColumnStatistic buildValidColumnStatistic(ColumnStatistic columnStatistic, double numNulls) {
        double ndv = Math.min(columnStatistic.ndv, rowCount);
        if (numNulls > 0) {
            numNulls = Math.max(1, Math.min(numNulls, rowCount - ndv));
        }
        // Capping a sketch after LIMIT supplies no information about the number of nulls.
        return new ColumnStatisticBuilder(columnStatistic).setNdv(ndv)
                .setDerivedNullCount(numNulls, columnStatistic.nullCountUnknown).build();
    }

    public boolean checkColumnStatsValid(ColumnStatistic columnStatistic, double rowCount) {
        return columnStatistic.ndv <= rowCount && columnStatistic.numNulls <= rowCount - columnStatistic.ndv;
    }

    public Statistics withSel(double sel) {
        return withSel(sel, 0);
    }

    public Statistics withSel(double notNullSel, double numNull) {
        notNullSel = StatsMathUtil.minNonNaN(notNullSel, 1);
        if (Double.isNaN(rowCount)) {
            return this;
        }
        double newCount = rowCount * notNullSel + numNull;
        return withRowCount(newCount);
    }

    public Statistics addColumnStats(Expression expression, ColumnStatistic columnStatistic) {
        expressionToColumnStats.put(expression, columnStatistic);
        return this;
    }

    public boolean isInputSlotsUnknown(Set<Slot> inputs) {
        boolean unknown = true;
        for (Slot input : inputs) {
            if (!(expressionToColumnStats.containsKey(input)
                    && expressionToColumnStats.get(input).isUnKnown)) {
                unknown = false;
            }
        }
        return unknown;
    }

    public double computeTupleSize(List<Slot> slots) {
        if (tupleSize <= 0) {
            double tempSize = 0.0;
            for (Slot slot : slots) {
                ColumnStatistic s = expressionToColumnStats.get(slot);
                if (s != null) {
                    double avgSize = s.avgSizeByte;
                    if (!Double.isFinite(avgSize)) {
                        avgSize = 1;
                    }
                    tempSize += Math.max(1, Math.min(CharacterType.DEFAULT_WIDTH, avgSize));
                }
            }
            tupleSize = Math.max(1, tempSize);
        }
        return tupleSize;
    }

    public List<Slot> getAllSlotsFromColumnStatsMap() {
        return expressionToColumnStats.keySet().stream()
                .filter(Slot.class::isInstance).map(expr -> (Slot) expr)
                .collect(Collectors.toList());
    }

    public double computeSize(List<Slot> slots) {
        return computeTupleSize(slots) * rowCount;
    }

    public double dataSizeFactor(List<Slot> slots) {
        boolean allUnknown = true;
        for (Slot slot : slots) {
            if (slot instanceof SlotReference) {
                Optional<Column> colOpt = ((SlotReference) slot).getOriginalColumn();
                if (colOpt.isPresent() && colOpt.get().isVisible()) {
                    ColumnStatistic colStats = expressionToColumnStats.get(slot);
                    if (colStats != null && !colStats.isUnKnown) {
                        allUnknown = false;
                        break;
                    }
                }
            }
        }
        if (allUnknown) {
            double lowerBound = 0.03;
            double upperBound = 0.07;
            return Math.min(Math.max(computeTupleSize(slots) / K_BYTES, lowerBound), upperBound);
        } else {
            return 0.05 * computeTupleSize(slots);
        }
    }

    @Override
    public String toString() {
        StringBuilder builder = new StringBuilder();
        if (isFromHbo) {
            builder.append("(hbo)");
        }
        if (Double.isNaN(rowCount)) {
            builder.append("NaN");
        } else if (Double.POSITIVE_INFINITY == rowCount) {
            builder.append("Infinite");
        } else if (Double.NEGATIVE_INFINITY == rowCount) {
            builder.append("-Infinite");
        } else {
            DecimalFormat format = new DecimalFormat("#,###.##");
            builder.append(format.format(rowCount));
        }
        if (deltaRowCount > 0) {
            builder.append("(").append((long) deltaRowCount).append(")");
        }
        if (actualRowCount != -1) {
            builder.append(" actualRows=").append(actualRowCount);
        }
        return builder.toString();
    }

    public String printColumnStats() {
        StringBuilder builder = new StringBuilder();
        for (Expression key : expressionToColumnStats.keySet()) {
            ColumnStatistic columnStatistic = expressionToColumnStats.get(key);
            builder.append("  ").append(key).append(" -> ").append(columnStatistic).append("\n");
        }
        return builder.toString();
    }

    public int getBENumber() {
        return 1;
    }

    public static double getValidSelectivity(double selectivity) {
        return selectivity < 0 ? 0 : (selectivity > 1 ? 1 : selectivity);
    }

    /**
     * merge this and other colStats.ndv, choose min
     */
    public void updateNdv(Statistics other) {
        for (Expression expr : expressionToColumnStats.keySet()) {
            ColumnStatistic otherColStats = other.findColumnStatistics(expr);
            if (otherColStats != null) {
                ColumnStatistic thisColStats = expressionToColumnStats.get(expr);
                if (thisColStats.ndv > otherColStats.ndv) {
                    expressionToColumnStats.put(expr,
                            new ColumnStatisticBuilder(thisColStats).setNdv(otherColStats.ndv).build());
                }
            }
        }
    }

    public String detail(String prefix) {
        StringBuilder builder = new StringBuilder();
        builder.append(prefix).append("rows=").append(rowCount).append("\n");
        builder.append(prefix).append("tupleSize=")
                .append(computeTupleSize(getAllSlotsFromColumnStatsMap())).append("\n");
        builder.append(prefix).append("width=").append(widthInJoinCluster).append("\n");
        List<SlotReference> slotList = expressionToColumnStats.keySet().stream()
                .filter(expr -> expr instanceof SlotReference)
                .map(expr -> (SlotReference) expr)
                .sorted(Comparator.comparing(e -> e.getExprId()))
                .collect(Collectors.toList());
        for (SlotReference slot : slotList) {
            builder.append(prefix).append(slot).append(" -> ").append(expressionToColumnStats.get(slot)).append("\n");
        }
        return builder.toString();
    }

    public int getWidthInJoinCluster() {
        return widthInJoinCluster;
    }

    public double getDeltaRowCount() {
        return deltaRowCount;
    }

    public void setDeltaRowCount(double deltaRowCount) {
        this.deltaRowCount = deltaRowCount;
    }

    public long getActualRowCount() {
        return actualRowCount;
    }

    public void setActualRowCount(long actualRowCount) {
        this.actualRowCount = actualRowCount;
    }

    public void setFromHbo(boolean isFromHbo) {
        this.isFromHbo = isFromHbo;
    }

    public boolean isFromHbo() {
        return this.isFromHbo;
    }

    public StatisticsBuilder cleanHotValues() {
        StatisticsBuilder builder = new StatisticsBuilder(this);
        for (Map.Entry<Expression, ColumnStatistic> entry : columnStatistics().entrySet()) {
            if (entry.getValue().getHotValues() != null) {
                builder.putColumnStatistics(entry.getKey(),
                        new ColumnStatisticBuilder(entry.getValue()).setHotValues(null).build());
            }
        }
        return builder;
    }
}
