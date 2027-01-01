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

import org.apache.doris.nereids.trees.expressions.Expression;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

public class StatisticsBuilder {

    private double rowCount;
    private int widthInJoinCluster = 1;
    private final Map<Expression, ColumnStatistic> expressionToColumnStats;

    private double deltaRowCount = 0.0;

    private boolean isFromHbo = false;
    private boolean unknownSnapshotRowCount;
    private boolean partitionPredicatesApplied;

    public StatisticsBuilder() {
        this.expressionToColumnStats = new HashMap<>();
    }

    public StatisticsBuilder(Statistics statistics) {
        this.rowCount = statistics.getRowCount();
        this.widthInJoinCluster = statistics.getWidthInJoinCluster();
        this.deltaRowCount = statistics.getDeltaRowCount();
        this.expressionToColumnStats = new HashMap<>();
        this.expressionToColumnStats.putAll(statistics.columnStatistics());
        this.isFromHbo = statistics.isFromHbo();
        // LIMIT and TopN cap the estimate but cannot turn a one-row placeholder into a measured count.
        this.unknownSnapshotRowCount = statistics.hasUnknownSnapshotRowCount();
        this.partitionPredicatesApplied = statistics.arePartitionPredicatesApplied();
    }

    public StatisticsBuilder setRowCount(double rowCount) {
        this.rowCount = rowCount;
        return this;
    }

    public StatisticsBuilder setWidthInJoinCluster(int widthInJoinCluster) {
        this.widthInJoinCluster = widthInJoinCluster;
        return this;
    }

    public StatisticsBuilder setDeltaRowCount(double deltaRowCount) {
        this.deltaRowCount = deltaRowCount;
        return this;
    }

    public StatisticsBuilder putColumnStatistics(
            Map<Expression, ColumnStatistic> expressionToColumnStats) {
        this.expressionToColumnStats.putAll(expressionToColumnStats);
        return this;
    }

    public StatisticsBuilder putColumnStatistics(Expression expression, ColumnStatistic columnStatistic) {
        expressionToColumnStats.put(expression, columnStatistic);
        return this;
    }

    public Set<Map.Entry<Expression, ColumnStatistic>> getExpressionColumnStatsEntries() {
        return expressionToColumnStats.entrySet();
    }

    public Statistics build() {
        Statistics result = new Statistics(rowCount, widthInJoinCluster, expressionToColumnStats,
                deltaRowCount, isFromHbo, unknownSnapshotRowCount);
        result.setPartitionPredicatesApplied(partitionPredicatesApplied);
        return result;
    }
}
