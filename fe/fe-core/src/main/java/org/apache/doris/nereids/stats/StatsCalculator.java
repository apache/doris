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

import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.AssertNumRowsElement;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.GroupPlan;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Aggregate;
import org.apache.doris.nereids.trees.plans.algebra.CatalogRelation;
import org.apache.doris.nereids.trees.plans.algebra.EmptyRelation;
import org.apache.doris.nereids.trees.plans.algebra.Filter;
import org.apache.doris.nereids.trees.plans.algebra.Generate;
import org.apache.doris.nereids.trees.plans.algebra.Join;
import org.apache.doris.nereids.trees.plans.algebra.Limit;
import org.apache.doris.nereids.trees.plans.algebra.OlapScan;
import org.apache.doris.nereids.trees.plans.algebra.PartitionTopN;
import org.apache.doris.nereids.trees.plans.algebra.Project;
import org.apache.doris.nereids.trees.plans.algebra.RecursiveCte;
import org.apache.doris.nereids.trees.plans.algebra.Relation;
import org.apache.doris.nereids.trees.plans.algebra.Repeat;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation;
import org.apache.doris.nereids.trees.plans.algebra.TopN;
import org.apache.doris.nereids.trees.plans.algebra.Union;
import org.apache.doris.nereids.trees.plans.algebra.Window;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalAssertNumRows;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalExcept;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalGenerate;
import org.apache.doris.nereids.trees.plans.logical.LogicalIntersect;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOdbcScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPartitionTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRecursiveUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalRecursiveUnionAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalRecursiveUnionProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalSchemaScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalTVFRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.trees.plans.logical.LogicalWorkTableReference;
import org.apache.doris.nereids.trees.plans.physical.PhysicalAssertNumRows;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEProducer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalDistribute;
import org.apache.doris.nereids.trees.plans.physical.PhysicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalExcept;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFilter;
import org.apache.doris.nereids.trees.plans.physical.PhysicalGenerate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalIntersect;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLimit;
import org.apache.doris.nereids.trees.plans.physical.PhysicalNestedLoopJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOdbcScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPartitionTopN;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalQuickSort;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRecursiveUnion;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRecursiveUnionAnchor;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRecursiveUnionProducer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRepeat;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSchemaScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalStorageLayerAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalStorageLayerAggregate.PushDownAggOp;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTVFRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTopN;
import org.apache.doris.nereids.trees.plans.physical.PhysicalUnion;
import org.apache.doris.nereids.trees.plans.physical.PhysicalWindow;
import org.apache.doris.nereids.trees.plans.physical.PhysicalWorkTableReference;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanVisitor;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.statistics.StatisticConstants;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.statistics.analysis.TableStatsMeta;
import org.apache.doris.statistics.cache.StatisticsCache.OlapTableStatistics;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.model.PartitionColumnStatistic;
import org.apache.doris.statistics.model.PartitionColumnStatisticBuilder;
import org.apache.doris.statistics.model.StatisticRange;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.statistics.model.StatisticsBuilder;
import org.apache.doris.statistics.util.Hll128;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.DoubleSupplier;
import java.util.stream.Collectors;

/**
 * Used to calculate the stats for each plan
 */
public class StatsCalculator extends DefaultPlanVisitor<Statistics, Void> {
    public static double DEFAULT_AGGREGATE_RATIO = 1 / 3.0;
    public static double AGGREGATE_COLUMN_CORRELATION_COEFFICIENT = 0.75;
    public static double DEFAULT_COLUMN_NDV_RATIO = 0.5;
    public static double RECURSIVE_CTE_EXPAND_RATIO = 5.0;

    protected static final Logger LOG = LogManager.getLogger(StatsCalculator.class);
    protected final GroupExpression groupExpression;

    protected boolean forbidUnknownColStats = false;

    protected Map<CTEId, Statistics> cteIdToStats;

    protected CascadesContext cascadesContext;
    protected ConnectContext connectContext = ConnectContext.get();

    public StatsCalculator(CascadesContext context) {
        this.groupExpression = null;
        this.cascadesContext = context;
    }

    /**
     * StatsCalculator
     * @param groupExpression group Expression
     * @param forbidUnknownColStats forbid UnknownColStats
     * @param cteIdToStats cteIdToStats
     * @param context CascadesContext
     */
    public StatsCalculator(GroupExpression groupExpression, boolean forbidUnknownColStats,
            Map<CTEId, Statistics> cteIdToStats, CascadesContext context) {
        this.groupExpression = groupExpression;
        this.forbidUnknownColStats = forbidUnknownColStats;
        this.cteIdToStats = Objects.requireNonNull(cteIdToStats, "CTEIdToStats can't be null");
        this.cascadesContext = context;
    }

    /**
     *
     * get the max row count of tables used in a query
     */
    public static double getMaxTableRowCount(List<LogicalCatalogRelation> scans, CascadesContext context) {
        StatsCalculator calculator = new StatsCalculator(context);
        double max = -1;
        for (LogicalCatalogRelation scan : scans) {
            // Runtime filter sizing must see the same snapshot as the join reorder guard.
            max = Math.max(calculator.getTableRowCount(scan), max);
        }
        return max;
    }

    /**
     * disable join reorder if
     * 1. any table rowCount is not available, or
     * 2. col stats ndv=0 but minExpr or maxExpr is not null
     * 3. ndv > 10 * rowCount
     */
    public static Optional<String> disableJoinReorderIfStatsInvalid(List<CatalogRelation> scans,
            CascadesContext context) {
        StatsCalculator calculator = new StatsCalculator(context);
        if (ConnectContext.get() == null) {
            // ut case
            return Optional.empty();
        }
        boolean enableDebugLog = LOG.isDebugEnabled();
        for (CatalogRelation scan : scans) {
            double rowCount = calculator.getTableRowCount(scan);
            // Snapshot counts can fall below -1 when position deletes outnumber live records.
            // Never reorder joins using the one-row fallback for an unknown count.
            if (rowCount < 0) {
                if (enableDebugLog) {
                    LOG.debug("disable join reorder since row count not available: "
                            + scan.getTable().getNameWithFullQualifiers());
                }
                disableJoinReorderForInvalidStats(context);
                return Optional.of("table[" + scan.getTable().getName() + "] row count is invalid");
            }
            if (scan instanceof OlapScan) {
                // ndv abnormal
                Optional<String> reason = calculator.checkNdvValidation((OlapScan) scan, rowCount);
                if (reason.isPresent()) {
                    disableJoinReorderForInvalidStats(context);
                    if (enableDebugLog) {
                        LOG.debug("disable join reorder since col stats invalid: " + reason.get());
                    }
                    return reason;
                }
            }
        }
        return Optional.empty();
    }

    private static void disableJoinReorderForInvalidStats(CascadesContext context) {
        SessionVariable sessionVariable = context.getConnectContext().getSessionVariable();
        if (!sessionVariable.isDisableJoinReorder()
                && sessionVariable.setVarOnce(SessionVariable.DISABLE_JOIN_REORDER, "true")) {
            context.getStatementContext().markJoinReorderDisabledByStats();
        }
    }

    /**
     * estimate
     */
    public void estimate() {
        Plan plan = groupExpression.getPlan();
        Statistics newStats;
        try {
            newStats = plan.accept(this, null);
        } catch (Exception e) {
            // throw exception in debug mode
            if (SessionVariable.isFeDebug()) {
                throw e;
            }
            LOG.warn("stats calculation failed, plan " + plan.toString(), e);
            // use unknown stats or the first child's stats
            if (plan.children().isEmpty() || !(plan.child(0) instanceof GroupPlan)) {
                Map<Expression, ColumnStatistic> columnStatisticMap = new HashMap<>();
                for (Slot slot : plan.getOutput()) {
                    columnStatisticMap.put(slot, ColumnStatistic.createUnknownByDataType(slot.getDataType()));
                }
                newStats = new Statistics(1, 1, columnStatisticMap);
            } else {
                newStats = ((GroupPlan) plan.child(0)).getStats();
            }
        }
        newStats.enforceValid();

        // We ensure that the rowCount remains unchanged in order to make the cost of each plan comparable.
        if (groupExpression.getOwnerGroup().getStatistics() == null) {
            boolean isReliable = true;
            for (Expression expression : groupExpression.getPlan().getExpressions()) {
                if (newStats.isInputSlotsUnknown(expression.getInputSlots())) {
                    isReliable = false;
                    break;
                }
            }
            groupExpression.getOwnerGroup().setStatsReliable(isReliable);
            groupExpression.getOwnerGroup().setStatistics(newStats);
        } else {
            // the reason why we update col stats here.
            // consider join between 3 tables: A/B/C with join condition: A.id=B.id=C.id and a filter: C.id=1
            // in the final join result, the ndv of A.id/B.id/C.id should be 1
            // suppose we have 2 candidate plans
            // plan1: (A join B on A.id=B.id) join C on B.id=C.id
            // plan2:(B join C)join A
            // suppose plan1 is estimated before plan2
            //
            // after estimate the outer join of plan1 (join C), we update B.id.ndv=1, but A.id.ndv is not updated
            // then we estimate plan2. the stats of plan2 is denoted by stats2. obviously, stats2.A.id.ndv is 1
            // now we update OwnerGroup().getStatistics().A.id.ndv to 1
            groupExpression.getOwnerGroup().getStatistics().updateNdv(newStats);
        }
        groupExpression.setEstOutputRowCount(newStats.getRowCount());
        groupExpression.setStatDerived(true);
    }

    // For unit test only
    public static void estimate(GroupExpression groupExpression, CascadesContext context) {
        StatsCalculator statsCalculator = new StatsCalculator(groupExpression, false,
                Collections.emptyMap(), context);
        statsCalculator.estimate();
    }

    @Override
    public Statistics visitLogicalSink(LogicalSink<? extends Plan> logicalSink, Void context) {
        return groupExpression.childStatistics(0);
    }

    @Override
    public Statistics visitLogicalEmptyRelation(LogicalEmptyRelation emptyRelation, Void context) {
        return computeEmptyRelation(emptyRelation);
    }

    @Override
    public Statistics visitLogicalLimit(LogicalLimit<? extends Plan> limit, Void context) {
        return computeLimit(limit, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitPhysicalLimit(PhysicalLimit<? extends Plan> limit, Void context) {
        return computeLimit(limit, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitLogicalOneRowRelation(LogicalOneRowRelation oneRowRelation, Void context) {
        return computeOneRowRelation(oneRowRelation.getProjects());
    }

    @Override
    public Statistics visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate, Void context) {
        return computeAggregate(aggregate, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitLogicalRepeat(LogicalRepeat<? extends Plan> repeat, Void context) {
        return computeRepeat(repeat, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitLogicalFilter(LogicalFilter<? extends Plan> filter, Void context) {
        return computeFilter(filter, groupExpression.childStatistics(0));
    }

    /**
     * The rows loaded into the base index which the collected column statistics don't describe yet, i.e. the
     * population {@link FilterEstimation#estimate} retries a zero estimate with. It is deliberately not
     * restricted to an index which keeps one row per base row: such an index must not add the delta to its own
     * row count ({@link TableStatsMeta#getRowCountWithDeltaRows} gates that), but stale column statistics
     * affect every index in the same way, and for an index which aggregates the rows the delta is an upper
     * bound of the rows it gained.
     */
    @VisibleForTesting
    long computeDeltaRowCount(OlapScan olapScan) {
        OlapTable olapTable = olapScan.getTable();
        AnalysisManager analysisManager = Env.getCurrentEnv().getAnalysisManager();
        TableStatsMeta tableMeta = analysisManager.findTableStatsStatus(olapTable.getId());
        long deltaRowCount = 0;
        if (tableMeta != null) {
            deltaRowCount = tableMeta.getBaseIndexDeltaRowCount(olapTable);
        }
        return deltaRowCount;
    }

    private ColumnStatistic getColumnStatsFromTableCache(CatalogRelation catalogRelation, SlotReference slot) {
        long idxId = -1;
        if (catalogRelation instanceof OlapScan) {
            idxId = ((OlapScan) catalogRelation).getSelectedIndexId();
        }
        return getColumnStatistic(catalogRelation.getTable(), slot.getName(), idxId);
    }

    private double getSelectedPartitionRowCount(OlapScan olapScan, DoubleSupplier tableFallback) {
        // the number of partitions whose row count is not available
        double unknownPartitionCount = 0;
        double partRowCountSum = 0;
        for (long id : olapScan.getSelectedPartitionIds()) {
            long partRowCount = olapScan.getTable()
                    .getRowCountForPartitionIndex(id, olapScan.getSelectedIndexId(), true);
            if (partRowCount == -1) {
                unknownPartitionCount++;
            } else {
                partRowCountSum += partRowCount;
            }
        }
        // estimate row count for unknownPartitionCount
        if (unknownPartitionCount > 0) {
            // Whole-index totals cover permanent partitions only. A scan may select temporary partitions.
            int tablePartitions = olapScan.getTable().getPartitionNum();
            double tableRowCount = tablePartitions > 0 ? tableFallback.getAsDouble() : -1;
            // Preserve unknown when neither any selected partition nor the ordinary table can size this scan.
            if (hasScanRowCountEstimates(olapScan) && tableRowCount < 0
                    && unknownPartitionCount == olapScan.getSelectedPartitionIds().size()) {
                return -1;
            }
            // each selected partition has at least one row
            partRowCountSum += tableRowCount < 0 ? unknownPartitionCount
                    : Math.max(unknownPartitionCount, tableRowCount * unknownPartitionCount / tablePartitions);
        }
        return partRowCountSum;
    }

    private void setHasUnknownColStatsInStatementContext() {
        if (ConnectContext.get() != null && ConnectContext.get().getStatementContext() != null) {
            ConnectContext.get().getStatementContext().setHasUnknownColStats(true);
        }
    }

    private void checkIfUnknownStatsUsedAsKey(StatisticsBuilder builder) {
        if (ConnectContext.get() != null && ConnectContext.get().getStatementContext() != null) {
            for (Map.Entry<Expression, ColumnStatistic> entry : builder.getExpressionColumnStatsEntries()) {
                if (entry.getKey() instanceof SlotReference
                        && ConnectContext.get().getStatementContext().isKeySlot((SlotReference) entry.getKey())) {
                    if (entry.getValue().isUnKnown) {
                        ConnectContext.get().getStatementContext().setHasUnknownColStats(true);
                        break;
                    }
                }
            }
        }
    }

    private double getTableRowCount(CatalogRelation scan) {
        if (scan instanceof OlapScan) {
            return getOlapTableRowCount((OlapScan) scan);
        } else {
            return FileScanStats.resolve(scan).rowCount();
        }
    }

    private static boolean hasScanRowCountEstimates(OlapScan scan) {
        return scan.getTable() instanceof OlapTableWrapper
                && ((OlapTableWrapper) scan.getTable()).hasRowCountEstimates(scan.getSelectedIndexId());
    }

    private boolean isRegisteredRowCount(OlapScan olapScan) {
        return !hasScanRowCountEstimates(olapScan) && hasUserInjectedStats(olapScan.getTable());
    }

    private boolean hasUserInjectedStats(OlapTable table) {
        AnalysisManager analysisManager = Env.getCurrentEnv().getAnalysisManager();
        TableStatsMeta tableMeta = analysisManager.findTableStatsStatus(table.getId());
        return tableMeta != null && tableMeta.userInjected;
    }

    /**
     * if the table is not analyzed and BE does not report row count, return -1
     */
    private double getOlapTableRowCount(OlapScan olapScan) {
        // Explicit estimates are scoped to the selected partitions; only unknown partitions need a table-wide count.
        return hasScanRowCountEstimates(olapScan)
                ? getSelectedPartitionRowCount(olapScan, () -> getOrdinaryOlapTableRowCount(olapScan))
                : getOrdinaryOlapTableRowCount(olapScan);
    }

    private double getOrdinaryOlapTableRowCount(OlapScan olapScan) {
        OlapTable olapTable = olapScan.getTable();
        AnalysisManager analysisManager = Env.getCurrentEnv().getAnalysisManager();
        TableStatsMeta tableMeta = analysisManager.findTableStatsStatus(olapScan.getTable().getId());
        double rowCount = -1;
        if (tableMeta != null && tableMeta.userInjected) {
            rowCount = tableMeta.getRowCount(olapScan.getSelectedIndexId());
        } else {
            rowCount = olapTable.getRowCountForIndex(olapScan.getSelectedIndexId(), true);
            if (rowCount == -1) {
                if (tableMeta != null) {
                    // The collected row count and the rows loaded since it was collected are read as one
                    // snapshot.
                    rowCount = tableMeta.getRowCountWithDeltaRows(olapTable, olapScan.getSelectedIndexId());
                }
            }
        }
        return rowCount;
    }

    // check validation of ndv.
    private Optional<String> checkNdvValidation(OlapScan olapScan, double rowCount) {
        // Validation can run before the statistics cache finishes loading.
        Statistics streamStats = needsStreamColumnStatistics(olapScan) ? computeOlapScan(olapScan, false) : null;
        OlapTableStatistics olapTableStats = streamStats == null ? getOlapScanSourceStatistics(olapScan) : null;
        boolean explicitScanEstimate = hasScanRowCountEstimates(olapScan);
        for (Slot slot : ((Plan) olapScan).getOutput()) {
            if (isVisibleSlotReference(slot)) {
                ColumnStatistic cache = streamStats == null
                        ? olapTableStats.getColumnStatistics(slot.getName(), connectContext)
                        : streamStats.findColumnStatistics(slot);
                if (!cache.isUnKnown) {
                    // Validate an adjusted stream statistic against its scan population. A cached
                    // source statistic still describes its original population.
                    double columnPopulation = streamStats != null ? streamStats.getRowCount()
                            : (explicitScanEstimate ? cache.count : rowCount);
                    if ((cache.ndv == 0 && (cache.minExpr != null || cache.maxExpr != null))
                            || cache.ndv > columnPopulation * 10) {
                        return Optional.of("slot " + slot.getName() + " has invalid column stats: " + cache);
                    }
                }
            }
        }
        return Optional.empty();
    }

    /** Compute statistics for an OLAP scan or a stream read lowered to an OLAP scan. */
    public Statistics computeOlapScan(OlapScan scan) {
        return computeOlapScan(scan, true);
    }

    private Statistics computeOlapScan(OlapScan scan, boolean reportUnknownStats) {
        double scanRowCount = getOlapTableRowCount(scan);
        double tableRowCount = Math.max(1, scanRowCount);
        boolean streamRead = needsStreamColumnStatistics(scan);
        boolean explicitScanEstimate = hasScanRowCountEstimates(scan);
        if (!streamRead && !explicitScanEstimate) {
            Optional<Statistics> mvStats = getDerivedMvScanStatistics(scan, tableRowCount);
            if (mvStats.isPresent()) {
                return mvStats.get();
            }
        }
        Optional<Statistics> unknownStats = getUnknownOlapScanStatistics(scan, tableRowCount);
        if (unknownStats.isPresent()) {
            if (reportUnknownStats) {
                setHasUnknownColStatsInStatementContext();
            }
            return unknownStats.get();
        }

        boolean useSelectedPartitions = !hasUserInjectedStats(scan.getTable())
                && scan.getSelectedPartitionIds().size() < scan.getTable().getPartitionNum();
        // Wrapper estimates already cover the selected partitions.
        boolean estimatePartitionRows = useSelectedPartitions && !explicitScanEstimate;
        double rowCount = estimatePartitionRows
                ? getSelectedPartitionRowCount(scan, () -> tableRowCount) : tableRowCount;
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount);
        OlapTableStatistics sourceStats = getOlapScanSourceStatistics(scan);
        if (streamRead) {
            // Keep an unavailable estimate out of the column-distribution calculation.
            double columnRowCount = !estimatePartitionRows && scanRowCount < 0 ? scanRowCount : rowCount;
            computeOlapStreamScan(scan, columnRowCount, sourceStats, builder);
        } else {
            // Table-wide changes since ANALYZE can fall outside a stream scan's offset range.
            builder.setDeltaRowCount(computeDeltaRowCount(scan));
            computeNormalOlapScan(scan, tableRowCount, rowCount, useSelectedPartitions, sourceStats, builder);
        }
        if (reportUnknownStats) {
            checkIfUnknownStatsUsedAsKey(builder);
        }
        Statistics scanStats = computeVirtualColumnStats(scan, builder.build());
        // A table-level row estimate covers all permanent partitions.
        return scan.getPartitionPrunablePredicates()
                .filter(proof -> useSelectedPartitions || (explicitScanEstimate && scan.isBaseTableScan())
                        || proof.coversPartitions(scan.getTable().getPartitionIds()))
                .map(proof -> proof.getPrunableConjunctsForScan(scan))
                .filter(conjuncts -> !conjuncts.isEmpty())
                .map(conjuncts -> withPartitionPredicateProof(scan, scanStats, conjuncts))
                .orElse(scanStats);
    }

    private Optional<Statistics> getDerivedMvScanStatistics(OlapScan scan, double tableRowCount) {
        OlapTable table = scan.getTable();
        if (scan.getSelectedIndexId() == table.getBaseIndexId() && !(table instanceof MTMV)) {
            return Optional.empty();
        }
        Optional<Statistics> optStats = ConnectContext.get().getStatementContext()
                .getStatistics(((Relation) scan).getRelationId());
        LOG.info("computeOlapScan optStats isPresent {}, tableRowCount is {}, table name is {}",
                optStats.isPresent(), tableRowCount, table.getQualifiedName());
        if (!optStats.isPresent()) {
            return Optional.empty();
        }
        // An injected row count takes precedence over delayed partition reports.
        double selectedPartitionsRowCount = isRegisteredRowCount(scan)
                ? tableRowCount : getSelectedPartitionRowCount(scan, () -> tableRowCount);
        LOG.info("computeOlapScan optStats is {}, selectedPartitionsRowCount is {}",
                optStats.get(), selectedPartitionsRowCount);
        Statistics derivedStats = optStats.get();
        if (selectedPartitionsRowCount >= derivedStats.getRowCount()) {
            for (Slot slot : ((Relation) scan).getOutput()) {
                if (derivedStats.findColumnStatistics(slot) == null) {
                    derivedStats.addColumnStats(slot,
                            new ColumnStatisticBuilder(ColumnStatistic.UNKNOWN, derivedStats.getRowCount()).build());
                }
            }
            return optStats;
        }
        return Optional.empty();
    }

    private Optional<Statistics> getUnknownOlapScanStatistics(OlapScan scan, double rowCount) {
        ConnectContext context = ConnectContext.get();
        ColumnStatistic unknown;
        if (StatisticConstants.isSystemTable(scan.getTable()) || !FeConstants.enableInternalSchemaDb
                || context == null || context.getState().isPlanWithUnKnownColumnStats()) {
            unknown = ColumnStatistic.UNKNOWN;
        } else if (!context.getSessionVariable().enableStats) {
            // Keep the scan row count on the unknown statistic used by shape tests.
            unknown = new ColumnStatisticBuilder(ColumnStatistic.UNKNOWN, rowCount).build();
        } else {
            return Optional.empty();
        }
        StatisticsBuilder builder = new StatisticsBuilder().setRowCount(rowCount);
        for (Slot slot : ((Plan) scan).getOutput()) {
            builder.putColumnStatistics(slot, unknown);
        }
        return Optional.of(builder.build());
    }

    private void computeNormalOlapScan(OlapScan scan, double tableRowCount, double rowCount,
            boolean useSelectedPartitions, OlapTableStatistics sourceStats, StatisticsBuilder builder) {
        OlapTable table = scan.getTable();
        List<String> partitionNames = useSelectedPartitions
                ? getSelectedPartitionNames(scan, table) : Collections.emptyList();
        PartitionType partitionType = useSelectedPartitions ? table.getPartitionType() : PartitionType.UNPARTITIONED;
        for (Slot slot : ((Plan) scan).getOutput()) {
            if (!isVisibleSlotReference(slot)) {
                builder.putColumnStatistics(slot, ColumnStatistic.UNKNOWN);
                continue;
            }
            ColumnStatistic source = getPartitionColumnStatistic(sourceStats, slot.getName(), partitionNames);
            boolean useTableStats = source == null;
            if (useTableStats) {
                source = sourceStats.getColumnStatistics(slot.getName(), connectContext);
            }
            SlotReference slotReference = (SlotReference) slot;
            if (partitionType == PartitionType.RANGE) {
                source = updateMinMaxForTheFirstRangePartitionKey(table, partitionNames, slotReference, source);
            }
            ColumnStatisticBuilder columnBuilder = new ColumnStatisticBuilder(source, rowCount);
            columnBuilder.normalizeAvgSizeByte(slot.getDataType());
            if (useSelectedPartitions && useTableStats) {
                // Table-level NULLs cover the whole table. Partition-level NULLs already match the scan scope.
                columnBuilder.setNumNulls(columnBuilder.getNumNulls() * (rowCount / tableRowCount));
            }
            if (partitionType == PartitionType.LIST) {
                updateListPartitionKeyStats(table, partitionNames, slotReference, columnBuilder, useTableStats);
            }
            builder.putColumnStatistics(slot, columnBuilder.build());
        }
    }

    private List<String> getSelectedPartitionNames(OlapScan scan, OlapTable table) {
        List<String> names = new ArrayList<>(scan.getSelectedPartitionIds().size());
        for (long id : scan.getSelectedPartitionIds()) {
            names.add(table.getPartition(id).getName());
        }
        return names;
    }

    private boolean needsStreamColumnStatistics(OlapScan scan) {
        OlapTable table = scan.getTable();
        if (table instanceof OlapTableStreamWrapper) {
            return !((LogicalOlapTableStreamScan) scan).isReset();
        }
        if (table instanceof OlapChangelogTableWrapper) {
            return ((OlapChangelogTableWrapper) table).isStreamScan();
        }
        if (table instanceof OlapTableWrapper) {
            OlapTableWrapper wrapper = (OlapTableWrapper) table;
            // Fixed visible versions also wrap current/reset reads in cloud mode. Only an offset
            // range makes a base scan historical and requires a new column-statistics population.
            return scan.getSelectedPartitionIds().stream().anyMatch(id -> wrapper.getPartitionOffset(id) != null);
        }
        return false;
    }

    private OlapTable getOlapScanSourceTable(OlapTable table) {
        if (table instanceof OlapTableStreamWrapper) {
            return ((OlapTableStreamWrapper) table).getBaseTable();
        }
        if (table instanceof OlapChangelogTableWrapper && !((OlapChangelogTableWrapper) table).isStreamScan()) {
            return table;
        }
        if (table instanceof OlapTableWrapper) {
            return ((OlapTableWrapper) table).getOriginTable();
        }
        return table;
    }

    private long getOlapScanSourceIndexId(OlapScan scan, OlapTable sourceTable) {
        return scan.getTable() instanceof OlapChangelogTableWrapper
                ? sourceTable.getBaseIndexId() : scan.getSelectedIndexId();
    }

    private OlapTableStatistics getOlapScanSourceStatistics(OlapScan scan) {
        OlapTable table = scan.getTable();
        OlapTable sourceTable = getOlapScanSourceTable(table);
        if (sourceTable == table) {
            return Env.getCurrentEnv().getStatisticsCache().getOlapTableStats(scan);
        }
        return Env.getCurrentEnv().getStatisticsCache().getOlapTableStats(
                sourceTable, getOlapScanSourceIndexId(scan, sourceTable));
    }

    private void computeOlapStreamScan(OlapScan scan, double columnRowCount,
            OlapTableStatistics sourceStats, StatisticsBuilder builder) {
        OlapTable table = scan.getTable();
        OlapTable sourceTable = getOlapScanSourceTable(table);
        // ALTER TABLE ... SET STATS overrides previously collected partition statistics.
        List<String> partitionNames = isPartitionAnalyzeEnabled() && !hasUserInjectedStats(sourceTable)
                ? getSelectedPartitionNames(scan, sourceTable) : Collections.emptyList();
        for (Slot slot : ((Plan) scan).getOutput()) {
            String columnName = slot.getName();
            boolean beforeColumn = table instanceof OlapChangelogTableWrapper
                    && Column.isChangelogBeforeColumn(columnName);
            if (beforeColumn) {
                // Generated by Column.generateBeforeColName; the scan may hide this storage
                // slot while still using it to reconstruct a business column's before image.
                columnName = columnName.substring(Column.CHANGELOG_BEFORE_PREFIX.length(), columnName.length() - 2);
            }
            Column sourceColumn = sourceTable.getColumn(columnName);
            ColumnStatistic columnStats = ColumnStatistic.UNKNOWN;
            // Internal op/TSO/LSN and stream virtual columns have no visible source column.
            if ((isVisibleSlotReference(slot) || beforeColumn) && sourceColumn != null && sourceColumn.isVisible()) {
                ColumnStatistic source = getPartitionColumnStatistic(sourceStats, sourceColumn.getName(),
                        partitionNames);
                boolean usedPartitionStatistics = source != null;
                if (source == null) {
                    source = sourceStats.getColumnStatistics(sourceColumn.getName(), connectContext);
                }
                columnStats = estimateStreamColumnStatistics(source, columnRowCount, slot.getDataType());
                if (LOG.isDebugEnabled()) {
                    LOG.debug("Stream column stats: table={}, index={}, partitions={}, partitionStats={}, column={}, "
                                    + "source count/nulls/ndv={}/{}/{}, target rows={}, result={}",
                            sourceTable.getId(), getOlapScanSourceIndexId(scan, sourceTable), partitionNames,
                            usedPartitionStatistics,
                            sourceColumn.getName(),
                            source.count, source.numNulls, source.ndv, columnRowCount, columnStats);
                }
            }
            builder.putColumnStatistics(slot, columnStats);
        }
    }

    /**
     * Estimate a stream/historical scan from one unmodified source population. Its NULL fraction
     * is an approximation, including for DELETE/UPDATE_BEFORE.
     */
    @VisibleForTesting
    static ColumnStatistic estimateStreamColumnStatistics(ColumnStatistic source, double rowCount, DataType dataType) {
        if (rowCount == 0) {
            return new ColumnStatisticBuilder().setNdv(0).setNumNulls(0).setAvgSizeByte(0).build();
        }
        if (rowCount < 0 || source.isUnKnown || source.count <= 0) {
            return ColumnStatistic.UNKNOWN;
        }
        double numNulls = Math.min(rowCount, Math.max(0, rowCount * (source.numNulls / source.count)));
        double ndv = Math.min(source.ndv, rowCount - numNulls);
        if (numNulls > rowCount - ndv) {
            // Match enforceValid's subtraction order so rounding cannot inflate fractional NULL counts.
            ndv = Math.nextDown(ndv);
        }
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(source, rowCount)
                .setNumNulls(numNulls)
                .setNdv(ndv)
                // The source bounds may exclude values visible at the scan's offset.
                .setMinValue(Double.NEGATIVE_INFINITY)
                .setMaxValue(Double.POSITIVE_INFINITY)
                .setMinExpr(null)
                .setMaxExpr(null)
                .setDataSize(0)
                .setOriginal(null)
                .setHotValues(null);
        builder.normalizeAvgSizeByte(dataType);
        return builder.build();
    }

    private Statistics computeVirtualColumnStats(OlapScan relation, Statistics stats) {
        List<NamedExpression> virtualColumns;
        if (relation instanceof LogicalOlapScan) {
            virtualColumns = ((LogicalOlapScan) relation).getVirtualColumns();
        } else if (relation instanceof PhysicalOlapScan) {
            virtualColumns = ((PhysicalOlapScan) relation).getVirtualColumns();
        } else {
            return stats;
        }
        if (virtualColumns.isEmpty()) {
            return stats;
        }
        StatisticsBuilder builder = new StatisticsBuilder(stats);
        for (NamedExpression virtualColumn : virtualColumns) {
            ColumnStatistic colStats = ExpressionEstimation.estimate(virtualColumn, stats);
            builder.putColumnStatistics(virtualColumn.toSlot(), colStats);
        }
        return builder.build();
    }

    private double convertLegacyLiteralToDouble(LiteralExpr literal) throws org.apache.doris.common.AnalysisException {
        return StatisticsUtil.convertToDouble(literal.getType(), literal.getStringValue());
    }

    // A LIST definition bounds the domain even for disjoint predicates and multi-column keys.
    private void updateListPartitionKeyStats(OlapTable table, List<String> partitionNames, SlotReference slot,
            ColumnStatisticBuilder stats, boolean useTableStats) {
        List<Column> columns = table.getPartitionColumns();
        int index = columns.indexOf(slot.getOriginalColumn().get());
        if (index == -1 || stats.isUnknown()) {
            return;
        }
        if (useTableStats) {
            // Table-wide frequencies do not describe a strict subset of the partitions.
            stats.setHotValues(null);
        }
        // A single-column LIST already has unique values. Only tuple components need deduplication.
        Set<LiteralExpr> distinct = columns.size() == 1 ? null : new HashSet<>();
        int ndv = 0;
        boolean hasNull = false;
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        LiteralExpr minExpr = null;
        LiteralExpr maxExpr = null;
        boolean overlaps = false;
        try {
            for (String name : partitionNames) {
                ListPartitionItem item = (ListPartitionItem) table.getPartitionItemOrAnalysisException(name);
                if (item.isDefaultPartition()) {
                    return;
                }
                for (PartitionKey key : item.getItems()) {
                    LiteralExpr value = key.getKeys().get(index);
                    if (value.isNullLiteral()) {
                        hasNull = true;
                        continue;
                    }
                    if (distinct == null || distinct.add(value)) {
                        ndv++;
                    }
                    double current = convertLegacyLiteralToDouble(value);
                    overlaps |= current >= stats.getMinValue() && current <= stats.getMaxValue();
                    if (current < min) {
                        min = current;
                        minExpr = value;
                    }
                    if (current > max) {
                        max = current;
                        maxExpr = value;
                    }
                }
            }
            if (ndv == 0) {
                stats.setNdv(0).setNumNulls(stats.getCount())
                        .setMinValue(Double.NEGATIVE_INFINITY).setMinExpr(null)
                        .setMaxValue(Double.POSITIVE_INFINITY).setMaxExpr(null);
                return;
            }
            if (!hasNull) {
                stats.setNumNulls(0).setNdv(Math.max(1, stats.getNdv()));
            }
            stats.setNdv(Math.min(stats.getNdv(), Math.min(ndv, stats.getCount())));
            // A stale cached range can sit entirely in a gap between two selected LIST values.
            if (!overlaps || min > stats.getMinValue()) {
                stats.setMinValue(min).setMinExpr(minExpr);
            }
            if (!overlaps || max < stats.getMaxValue()) {
                stats.setMaxValue(max).setMaxExpr(maxExpr);
            }
        } catch (org.apache.doris.common.AnalysisException e) {
            LOG.debug(e.getMessage());
        }
    }

    private ColumnStatistic updateMinMaxForTheFirstRangePartitionKey(OlapTable olapTable,
            List<String> selectedPartitionNames,
            SlotReference slot, ColumnStatistic cache) {
        int partitionColumnIdx = olapTable.getPartitionColumns().indexOf(slot.getOriginalColumn().get());
        // for multi partition keys, only the first partition key need to adjust min/max
        if (partitionColumnIdx == 0) {
            // update partition column min/max by partition info
            try {
                LiteralExpr minExpr = null;
                LiteralExpr maxExpr = null;
                double minValue = 0;
                double maxValue = 0;
                for (String selectedPartitionName : selectedPartitionNames) {
                    PartitionItem item = olapTable.getPartitionItemOrAnalysisException(
                            selectedPartitionName);
                    if (item instanceof RangePartitionItem) {
                        RangePartitionItem ri = (RangePartitionItem) item;
                        Range<PartitionKey> range = ri.getItems();
                        PartitionKey upper = range.upperEndpoint();
                        PartitionKey lower = range.lowerEndpoint();
                        if (maxExpr == null) {
                            maxExpr = upper.getKeys().get(partitionColumnIdx);
                            maxValue = convertLegacyLiteralToDouble(maxExpr);
                            minExpr = lower.getKeys().get(partitionColumnIdx);
                            minValue = convertLegacyLiteralToDouble(minExpr);
                        } else {
                            double currentValue = convertLegacyLiteralToDouble(upper.getKeys()
                                    .get(partitionColumnIdx));
                            if (currentValue > maxValue) {
                                maxValue = currentValue;
                                maxExpr = upper.getKeys().get(partitionColumnIdx);
                            }
                            currentValue = convertLegacyLiteralToDouble(lower.getKeys().get(partitionColumnIdx));
                            if (currentValue < minValue) {
                                minValue = currentValue;
                                minExpr = lower.getKeys().get(partitionColumnIdx);
                            }
                        }
                    }
                }
                if (minExpr != null) {
                    cache = updateMinMax(cache, minValue, minExpr, maxValue, maxExpr);
                }
            } catch (org.apache.doris.common.AnalysisException e) {
                LOG.debug(e.getMessage());
            }
        }
        return cache;
    }

    private ColumnStatistic updateMinMax(ColumnStatistic cache, double minValue, LiteralExpr minExpr,
            double maxValue, LiteralExpr maxExpr) {
        boolean shouldUpdateCache = false;
        if (!cache.isUnKnown) {
            // merge the min/max with cache.
            // example: min/max range in cache is [10-20]
            // range from partition def is [15-30]
            // the final range is [15-20]
            if (cache.minValue > minValue) {
                minValue = cache.minValue;
                minExpr = cache.minExpr;
            } else {
                shouldUpdateCache = true;
            }
            if (cache.maxValue < maxValue) {
                maxValue = cache.maxValue;
                maxExpr = cache.maxExpr;
            } else {
                shouldUpdateCache = true;
            }
            // if min/max is invalid, do not update cache
            if (minValue > maxValue) {
                shouldUpdateCache = false;
            }
        }

        if (shouldUpdateCache) {
            cache = new ColumnStatisticBuilder(cache)
                    .setMinExpr(minExpr)
                    .setMinValue(minValue)
                    .setMaxExpr(maxExpr)
                    .setMaxValue(maxValue)
                    .build();
        }
        return cache;
    }

    @Override
    public Statistics visitLogicalOlapScan(LogicalOlapScan olapScan, Void context) {
        return computeOlapScan(olapScan);
    }

    @Override
    public Statistics visitLogicalOlapTableStreamScan(LogicalOlapTableStreamScan olapScan, Void context) {
        return computeOlapScan(olapScan);
    }

    private boolean isVisibleSlotReference(Slot slot) {
        if (slot instanceof SlotReference) {
            Optional<Column> colOpt = ((SlotReference) slot).getOriginalColumn();
            if (colOpt.isPresent()) {
                return colOpt.get().isVisible();
            }
        }
        return false;
    }

    @Override
    public Statistics visitLogicalSchemaScan(LogicalSchemaScan schemaScan, Void context) {
        return computeCatalogRelation(schemaScan);
    }

    @Override
    public Statistics visitLogicalFileScan(LogicalFileScan fileScan, Void context) {
        return computeCatalogRelation(fileScan);
    }

    @Override
    public Statistics visitLogicalTVFRelation(LogicalTVFRelation tvfRelation, Void context) {
        return tvfRelation.getFunction().computeStats(tvfRelation.getOutput());
    }

    @Override
    public Statistics visitLogicalOdbcScan(LogicalOdbcScan odbcScan, Void context) {
        odbcScan.getExpressions();
        return computeCatalogRelation(odbcScan);
    }

    @Override
    public Statistics visitLogicalWorkTableReference(LogicalWorkTableReference workTableReference, Void context) {
        CTEId cteId = workTableReference.getCteId();
        Statistics prodStats = cteIdToStats.get(cteId);
        Preconditions.checkArgument(prodStats != null, String.format("Stats for CTE: %s not found", cteId));
        Statistics consumerStats = new Statistics(prodStats.getRowCount(), 1, new HashMap<>());
        // because recursive cte's anchor outputs are same as worktable's output, we compare slot name for simplicity
        Map<String, ColumnStatistic> columnStats = new HashMap<>();
        for (Map.Entry<Expression, ColumnStatistic> entry : prodStats.columnStatistics().entrySet()) {
            columnStats.put(entry.getKey().getExpressionName(), entry.getValue());
        }
        for (Slot slot : workTableReference.getOutput()) {
            ColumnStatistic colStats = columnStats.get(slot.getName());
            if (colStats == null) {
                continue;
            }
            consumerStats.addColumnStats(slot, colStats);
        }
        return new StatisticsBuilder()
                .setRowCount(Math.max(1, consumerStats.getRowCount()) * RECURSIVE_CTE_EXPAND_RATIO)
                .putColumnStatistics(consumerStats.columnStatistics())
                .build();
    }

    @Override
    public Statistics visitLogicalProject(LogicalProject<? extends Plan> project, Void context) {
        return computeProject(project, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitLogicalSort(LogicalSort<? extends Plan> sort, Void context) {
        return groupExpression.childStatistics(0);
    }

    @Override
    public Statistics visitLogicalTopN(LogicalTopN<? extends Plan> topN, Void context) {
        return computeTopN(topN, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitLogicalPartitionTopN(LogicalPartitionTopN<? extends Plan> partitionTopN, Void context) {
        return computePartitionTopN(partitionTopN, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join, Void context) {
        Statistics joinStats = computeJoin(join, groupExpression.childStatistics(0),
                groupExpression.childStatistics(1));
        // NOTE: physical operator visiting doesn't need the following
        // logic which will ONLY be used in no-stats estimation.
        joinStats = new StatisticsBuilder(joinStats).setWidthInJoinCluster(
                groupExpression.childStatistics(0).getWidthInJoinCluster()
                        + groupExpression.childStatistics(1).getWidthInJoinCluster()).build();
        return joinStats;
    }

    @Override
    public Statistics visitLogicalAssertNumRows(
            LogicalAssertNumRows<? extends Plan> assertNumRows, Void context) {
        return computeAssertNumRows(assertNumRows.getAssertNumRowsElement(), groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitLogicalRecursiveUnion(
            LogicalRecursiveUnion<? extends Plan, ? extends Plan> recursiveCte, Void context) {
        return computeRecursiveCte(recursiveCte,
                groupExpression.children()
                        .stream().map(Group::getStatistics).collect(Collectors.toList()));
    }

    @Override
    public Statistics visitLogicalRecursiveUnionAnchor(LogicalRecursiveUnionAnchor recursiveAnchor,
            Void context) {
        StatisticsBuilder builder = new StatisticsBuilder(groupExpression.childStatistics(0));
        Statistics statistics = builder.setWidthInJoinCluster(1).build();
        cteIdToStats.put(recursiveAnchor.getCteId(), statistics);
        return statistics;
    }

    @Override
    public Statistics visitLogicalRecursiveUnionProducer(LogicalRecursiveUnionProducer recursiveProducer,
            Void context) {
        return groupExpression.childStatistics(0);
    }

    @Override
    public Statistics visitLogicalUnion(
            LogicalUnion union, Void context) {
        return computeUnion(union,
                groupExpression.children()
                .stream().map(Group::getStatistics).collect(Collectors.toList()));
    }

    @Override
    public Statistics visitLogicalExcept(
            LogicalExcept except, Void context) {
        return computeExcept(except, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitLogicalIntersect(
            LogicalIntersect intersect, Void context) {
        List<Statistics> childrenStats = new ArrayList<>();
        for (int i = 0; i < intersect.arity(); i++) {
            childrenStats.add(groupExpression.childStatistics(i));
        }
        return computeIntersect(intersect, childrenStats);
    }

    @Override
    public Statistics visitLogicalGenerate(LogicalGenerate<? extends Plan> generate, Void context) {
        return computeGenerate(generate, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitLogicalWindow(LogicalWindow<? extends Plan> window, Void context) {
        return computeWindow(window, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitPhysicalSink(PhysicalSink<? extends Plan> physicalSink, Void context) {
        return groupExpression.childStatistics(0);
    }

    @Override
    public Statistics visitPhysicalWindow(PhysicalWindow window, Void context) {
        return computeWindow(window, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitPhysicalPartitionTopN(PhysicalPartitionTopN partitionTopN, Void context) {
        return computePartitionTopN(partitionTopN, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitPhysicalEmptyRelation(PhysicalEmptyRelation emptyRelation, Void context) {
        return computeEmptyRelation(emptyRelation);
    }

    @Override
    public Statistics visitPhysicalHashAggregate(PhysicalHashAggregate<? extends Plan> agg, Void context) {
        return computeAggregate(agg, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitPhysicalRepeat(PhysicalRepeat<? extends Plan> repeat, Void context) {
        return computeRepeat(repeat, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitPhysicalOneRowRelation(PhysicalOneRowRelation oneRowRelation, Void context) {
        return computeOneRowRelation(oneRowRelation.getProjects());
    }

    @Override
    public Statistics visitPhysicalOlapScan(PhysicalOlapScan olapScan, Void context) {
        return computeOlapScan(olapScan);
    }

    @Override
    public Statistics visitPhysicalSchemaScan(PhysicalSchemaScan schemaScan, Void context) {
        return computeCatalogRelation(schemaScan);
    }

    @Override
    public Statistics visitPhysicalWorkTableReference(PhysicalWorkTableReference workTableReference, Void context) {
        CTEId cteId = workTableReference.getCteId();
        Statistics prodStats = cteIdToStats.get(cteId);
        Preconditions.checkArgument(prodStats != null, String.format("Stats for CTE: %s not found", cteId));
        Statistics consumerStats = new Statistics(prodStats.getRowCount(), 1, new HashMap<>());
        // because recursive cte's anchor outputs are same as worktable's output, we compare slot name for simplicity
        Map<String, ColumnStatistic> columnStats = new HashMap<>();
        for (Map.Entry<Expression, ColumnStatistic> entry : prodStats.columnStatistics().entrySet()) {
            columnStats.put(entry.getKey().getExpressionName(), entry.getValue());
        }
        for (Slot slot : workTableReference.getOutput()) {
            ColumnStatistic colStats = columnStats.get(slot.getName());
            if (colStats == null) {
                continue;
            }
            consumerStats.addColumnStats(slot, colStats);
        }
        return new StatisticsBuilder()
                .setRowCount(Math.max(1, consumerStats.getRowCount()) * RECURSIVE_CTE_EXPAND_RATIO)
                .putColumnStatistics(consumerStats.columnStatistics())
                .build();
    }

    @Override
    public Statistics visitPhysicalFileScan(PhysicalFileScan fileScan, Void context) {
        return computeCatalogRelation(fileScan);
    }

    @Override
    public Statistics visitPhysicalStorageLayerAggregate(
            PhysicalStorageLayerAggregate storageLayerAggregate, Void context) {
        PhysicalRelation relation = storageLayerAggregate.getRelation();
        Statistics scanStats = relation.accept(this, context);
        if (storageLayerAggregate.getAggOp() == PushDownAggOp.MIN_MAX && relation instanceof PhysicalOlapScan) {
            List<Slot> slots = ((PhysicalOlapScan) relation).getOperativeSlots();
            if (slots.size() == 1 && slots.get(0).nullable()) {
                // Use the same estimate of effective input rows as a scan with the redundant NOT NULL filter.
                return new FilterEstimation().estimate(new Not(new IsNull(slots.get(0))), scanStats);
            }
        }
        return scanStats;
    }

    @Override
    public Statistics visitPhysicalTVFRelation(PhysicalTVFRelation tvfRelation, Void context) {
        return tvfRelation.getFunction().computeStats(tvfRelation.getOutput());
    }

    @Override
    public Statistics visitPhysicalOdbcScan(PhysicalOdbcScan odbcScan, Void context) {
        return computeCatalogRelation(odbcScan);
    }

    @Override
    public Statistics visitPhysicalQuickSort(PhysicalQuickSort<? extends Plan> sort, Void context) {
        return groupExpression.childStatistics(0);
    }

    @Override
    public Statistics visitPhysicalTopN(PhysicalTopN<? extends Plan> topN, Void context) {
        return computeTopN(topN, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitPhysicalHashJoin(
            PhysicalHashJoin<? extends Plan, ? extends Plan> hashJoin, Void context) {
        return computeJoin(hashJoin, groupExpression.childStatistics(0), groupExpression.childStatistics(1));
    }

    @Override
    public Statistics visitPhysicalNestedLoopJoin(
            PhysicalNestedLoopJoin<? extends Plan, ? extends Plan> nestedLoopJoin,
            Void context) {
        return computeJoin(nestedLoopJoin, groupExpression.childStatistics(0),
                groupExpression.childStatistics(1));
    }

    // TODO: We should subtract those pruned column, and consider the expression transformations in the node.
    @Override
    public Statistics visitPhysicalProject(PhysicalProject<? extends Plan> project, Void context) {
        return computeProject(project, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitPhysicalFilter(PhysicalFilter<? extends Plan> filter, Void context) {
        return computeFilter(filter, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitPhysicalDistribute(PhysicalDistribute<? extends Plan> distribute,
            Void context) {
        return groupExpression.childStatistics(0);
    }

    @Override
    public Statistics visitPhysicalAssertNumRows(PhysicalAssertNumRows<? extends Plan> assertNumRows,
            Void context) {
        return computeAssertNumRows(assertNumRows.getAssertNumRowsElement(), groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitPhysicalRecursiveUnion(PhysicalRecursiveUnion<? extends Plan, ? extends Plan> recursiveUnion,
            Void context) {
        return computeRecursiveCte(recursiveUnion, groupExpression.children()
                .stream().map(Group::getStatistics).collect(Collectors.toList()));
    }

    @Override
    public Statistics visitPhysicalRecursiveUnionAnchor(PhysicalRecursiveUnionAnchor recursiveUnionAnchor,
            Void context) {
        StatisticsBuilder builder = new StatisticsBuilder(groupExpression.childStatistics(0));
        Statistics statistics = builder.setWidthInJoinCluster(1).build();
        cteIdToStats.put(recursiveUnionAnchor.getCteId(), statistics);
        return statistics;
    }

    @Override
    public Statistics visitPhysicalRecursiveUnionProducer(PhysicalRecursiveUnionProducer recursiveUnionProducer,
            Void context) {
        return groupExpression.childStatistics(0);
    }

    @Override
    public Statistics visitPhysicalUnion(PhysicalUnion union, Void context) {
        return computeUnion(union, groupExpression.children()
                .stream().map(Group::getStatistics).collect(Collectors.toList()));
    }

    @Override
    public Statistics visitPhysicalExcept(PhysicalExcept except, Void context) {
        return computeExcept(except, groupExpression.childStatistics(0));
    }

    @Override
    public Statistics visitPhysicalIntersect(PhysicalIntersect intersect, Void context) {
        List<Statistics> childrenStats = new ArrayList<>();
        for (int i = 0; i < intersect.arity(); i++) {
            childrenStats.add(groupExpression.childStatistics(i));
        }
        return computeIntersect(intersect, childrenStats);
    }

    @Override
    public Statistics visitPhysicalGenerate(PhysicalGenerate<? extends Plan> generate, Void context) {
        return computeGenerate(generate, groupExpression.childStatistics(0));
    }

    /**
     * computeAssertNumRows
     */
    public Statistics computeAssertNumRows(AssertNumRowsElement assertNumRowsElement, Statistics inputStats) {
        long newRowCount;
        long rowCount = (long) inputStats.getRowCount();
        long desiredNumOfRows = assertNumRowsElement.getDesiredNumOfRows();
        switch (assertNumRowsElement.getAssertion()) {
            case EQ:
                newRowCount = desiredNumOfRows;
                break;
            case GE:
                newRowCount = inputStats.getRowCount() >= desiredNumOfRows ? rowCount : desiredNumOfRows;
                break;
            case GT:
                newRowCount = inputStats.getRowCount() > desiredNumOfRows ? rowCount : desiredNumOfRows;
                break;
            case LE:
                newRowCount = inputStats.getRowCount() <= desiredNumOfRows ? rowCount : desiredNumOfRows;
                break;
            case LT:
                newRowCount = inputStats.getRowCount() < desiredNumOfRows ? rowCount : desiredNumOfRows;
                break;
            case NE:
                return inputStats;
            default:
                throw new IllegalArgumentException("Unknown assertion: " + assertNumRowsElement.getAssertion());
        }
        Statistics newStatistics = inputStats.withRowCountAndEnforceValid(newRowCount);
        return new StatisticsBuilder(newStatistics).setWidthInJoinCluster(1).build();
    }

    /**
     * computeFilter
     */
    public Statistics computeFilter(Filter filter, Statistics inputStats) {
        Set<Expression> residual;
        if (inputStats.arePartitionPredicatesApplied()) {
            residual = filter.getResidualConjuncts();
        } else if (inputStats instanceof MvScanStatistics) {
            MvScanStatistics partitionStats = (MvScanStatistics) inputStats;
            residual = Sets.difference(filter.getConjuncts(), partitionStats.provenConjuncts);
        } else {
            Statistics result = new FilterEstimation().estimate(filter.getPredicate(), inputStats);
            // A filter cannot turn the planner minimum into a measured population.
            if (inputStats.hasUnknownSnapshotRowCount()) {
                result.markUnknownSnapshotRowCount();
            }
            return result;
        }
        Statistics filterInput = new Statistics(inputStats);
        if (residual.isEmpty()) {
            if (inputStats.getRowCount() == 0 && inputStats.getDeltaRowCount() > 0) {
                // Only a table-wide delta is available. Retry with the original partition restriction.
                return new FilterEstimation().estimate(filter.getPredicate(), filterInput);
            }
            filterInput.enforceValid();
            return filterInput;
        }
        boolean partitionPredicateRemoved = inputStats.arePartitionPredicatesApplied()
                && residual.size() < filter.getConjuncts().size();
        Statistics result = new FilterEstimation().estimate(ExpressionUtils.and(residual), filterInput,
                partitionPredicateRemoved);
        result.setPartitionPredicatesApplied(inputStats.arePartitionPredicatesApplied());
        return result;
    }

    private static Statistics withPartitionPredicateProof(OlapScan scan, Statistics statistics,
            Set<Expression> provenConjuncts) {
        if (scan.isBaseTableScan()) {
            statistics.setPartitionPredicatesApplied(true);
            return statistics;
        }
        // Keep MV estimates local to the scan. Reading an MV trait can itself invoke MV plan derivation.
        return new MvScanStatistics(statistics, provenConjuncts);
    }

    /** Preserve the original scan-local proof lifetime for MV scans. */
    private static final class MvScanStatistics extends Statistics {
        private final Set<Expression> provenConjuncts;

        private MvScanStatistics(Statistics statistics, Set<Expression> provenConjuncts) {
            super(statistics);
            this.provenConjuncts = provenConjuncts;
        }

        @Override
        public Statistics withRowCountAndEnforceValid(double rowCount) {
            // Memo recomputation preserves proof when the originating scan estimate is unchanged.
            Statistics result = withRowCount(rowCount);
            result.enforceValid();
            return rowCount == getRowCount() ? new MvScanStatistics(result, provenConjuncts) : result;
        }
    }

    private ColumnStatistic getColumnStatistic(TableIf table, String colName, long idxId) {
        if (connectContext != null && connectContext.getState().isPlanWithUnKnownColumnStats()) {
            return ColumnStatistic.UNKNOWN;
        }
        long catalogId;
        long dbId;
        try {
            DatabaseIf database = table.getDatabase();
            catalogId = database.getCatalog().getId();
            dbId = database.getId();
        } catch (Exception e) {
            // Use -1 for catalog id and db id when failed to get them from metadata.
            // This is OK because catalog id and db id is not in the hashcode function of ColumnStatistics cache
            // and the table id is globally unique.
            if (LOG.isDebugEnabled()) {
                LOG.debug(String.format("Fail to get catalog id and db id for table %s", table.getName()));
            }
            catalogId = -1;
            dbId = -1;
        }
        ColumnStatistic columnStatistics = Env.getCurrentEnv().getStatisticsCache().getColumnStatistics(
                catalogId, dbId, table.getId(), idxId, colName, connectContext);
        if (!columnStatistics.isUnKnown
                && columnStatistics.ndv == 0
                && (columnStatistics.minExpr != null || columnStatistics.maxExpr != null)
                && columnStatistics.numNulls == columnStatistics.count) {
            return ColumnStatistic.UNKNOWN;
        }
        return columnStatistics;
    }

    private boolean isPartitionAnalyzeEnabled() {
        return connectContext != null && connectContext.getSessionVariable().enablePartitionAnalyze;
    }

    /**
     * Merge the column statistics of the given partitions.
     *
     * <p>The returned statistic is scoped to the given partitions, i.e. its count and numNulls only
     * cover them. Returns null when partition statistics are disabled, no partitions are selected,
     * or any selected partition is missing stats, allowing callers to fall back to table-level stats.
     */
    private ColumnStatistic getPartitionColumnStatistic(
            OlapTableStatistics olapTableStatistics, String colName, List<String> partitionNames) {
        if (partitionNames.isEmpty() || !isPartitionAnalyzeEnabled()) {
            return null;
        }
        if (connectContext.getState().isPlanWithUnKnownColumnStats()) {
            return ColumnStatistic.UNKNOWN;
        }
        PartitionColumnStatisticBuilder builder = new PartitionColumnStatisticBuilder();
        boolean hasUnknown = false;
        // check if there is any unknown stats to avoid unnecessary partition column stats merge.
        List<PartitionColumnStatistic> pColStatsLists = new ArrayList<>(partitionNames.size());
        for (String partitionName : partitionNames) {
            PartitionColumnStatistic pcolStats
                    = olapTableStatistics.getPartitionColumnStatistics(partitionName, colName, connectContext);
            if (pcolStats.isUnKnown) {
                hasUnknown = true;
                break;
            }
            pColStatsLists.add(pcolStats);
        }
        if (hasUnknown) {
            return null;
        }
        boolean isFirst = true;
        // try to merge partition column stats
        for (PartitionColumnStatistic pcolStats : pColStatsLists) {
            if (isFirst) {
                // merge() mutates its HLL; never merge into the shared cache object's sketch.
                Hll128 ndv = new Hll128();
                ndv.merge(pcolStats.ndv);
                builder = new PartitionColumnStatisticBuilder(pcolStats).setNdv(ndv);
                isFirst = false;
            } else {
                builder.merge(pcolStats);
            }
        }
        return builder.toColumnStatistics();
    }

    /**
     * compute stats for catalogRelations except OlapScan
     */
    public Statistics computeCatalogRelation(CatalogRelation catalogRelation) {
        StatisticsBuilder builder = new StatisticsBuilder();
        // for FeUt, use ColumnStatistic.UNKNOWN
        if (!FeConstants.enableInternalSchemaDb
                || ConnectContext.get() == null
                || ConnectContext.get().getState().isInternal()) {
            builder.setRowCount(Math.max(1, catalogRelation.getTable().getRowCount()));
            for (Slot slot : catalogRelation.getOutput()) {
                builder.putColumnStatistics(slot, ColumnStatistic.UNKNOWN);
            }
            setHasUnknownColStatsInStatementContext();
            return builder.build();
        }

        FileScanStats scan = FileScanStats.resolve(catalogRelation);
        double tableRowCount = scan.rowCount();
        List<Slot> output = catalogRelation.getOutput();
        ImmutableSet.Builder<SlotReference> slotSetBuilder = ImmutableSet.builderWithExpectedSize(output.size());
        for (Slot slot : output) {
            if (slot instanceof SlotReference) {
                slotSetBuilder.add((SlotReference) slot);
            }
        }
        Set<SlotReference> slotSet = slotSetBuilder.build();
        // Disabling column estimates still permits row-count recovery for ordinary table scans.
        if (tableRowCount <= 0 && scan.snapshot().columnNdvs().isEmpty()) {
            for (SlotReference slot : slotSet) {
                tableRowCount = Math.max(getColumnStatsFromTableCache(catalogRelation, slot).count, tableRowCount);
            }
        }
        tableRowCount = Math.max(1, tableRowCount);
        for (SlotReference slot : slotSet) {
            ColumnStatistic cache = scan.useColumnCache() ? getColumnStatsFromTableCache(catalogRelation, slot)
                    : ColumnStatistic.UNKNOWN;
            builder.putColumnStatistics(slot, scan.column(slot, cache, tableRowCount));
        }
        checkIfUnknownStatsUsedAsKey(builder);
        Statistics result = builder.setRowCount(tableRowCount).build();
        if (scan.rowCount() < 0 && !scan.snapshot().columnNdvs().isEmpty()) {
            result.markUnknownSnapshotRowCount();
        }
        return result;
    }

    /**
     * computeJoin
     */
    public Statistics computeJoin(Join join, Statistics leftStats, Statistics rightStats) {
        return JoinEstimation.estimate(leftStats, rightStats, join);
    }

    /**
     * computeTopN
     */
    public Statistics computeTopN(TopN topN, Statistics inputStats) {
        return inputStats.cleanHotValues().build()
                .withRowCountAndEnforceValid(Math.min(inputStats.getRowCount(), topN.getLimit()));
    }

    /**
     * computePartitionTopN
     */
    public Statistics computePartitionTopN(PartitionTopN partitionTopN, Statistics inputStats) {
        double rowCount = inputStats.getRowCount();
        List<Expression> partitionKeys = partitionTopN.getPartitionKeys();
        if (!partitionTopN.hasGlobalLimit() && !partitionKeys.isEmpty()) {
            // If there is no global limit. So result for the cardinality estimation is:
            // NDV(partition key) * partitionLimit
            List<ColumnStatistic> partitionByKeyStats = partitionKeys.stream()
                    .map(partitionKey -> {
                        ColumnStatistic partitionKeyStats = inputStats.findColumnStatistics(partitionKey);
                        if (partitionKeyStats == null) {
                            partitionKeyStats = new ExpressionEstimation().visit(partitionKey, inputStats);
                        }
                        return partitionKeyStats;
                    })
                    .filter(s -> !s.isUnKnown)
                    .collect(Collectors.toList());
            if (partitionByKeyStats.isEmpty()) {
                // all column stats are unknown, use default ratio
                rowCount = rowCount * DEFAULT_COLUMN_NDV_RATIO;
            } else {
                rowCount = Math.min(rowCount, partitionByKeyStats.stream().map(s -> s.ndv)
                        .max(Double::compare).get() * partitionTopN.getPartitionLimit());
            }
        } else {
            rowCount = Math.min(rowCount, partitionTopN.getPartitionLimit());
        }
        // TODO: for the filter push down window situation, we will prune the row count twice
        //  because we keep the pushed down filter. And it will be calculated twice, one of them in 'PartitionTopN'
        //  and the other is in 'Filter'. It's hard to dismiss.
        StatisticsBuilder builder = inputStats.cleanHotValues();
        return builder.build().withRowCountAndEnforceValid(rowCount);
    }

    /**
     * computeLimit
     */
    public Statistics computeLimit(Limit limit, Statistics inputStats) {
        StatisticsBuilder builder = inputStats.cleanHotValues();
        return builder.build().withRowCountAndEnforceValid(Math.min(inputStats.getRowCount(), limit.getLimit()));
    }

    /**
     * computeAggregate
     */
    public static double estimateGroupByRowCount(List<Expression> groupByExpressions, Statistics childStats) {
        double rowCount = 1;
        // if there is group-bys, output row count is childStats.getRowCount() * DEFAULT_AGGREGATE_RATIO,
        // o.w. output row count is 1
        // example: select sum(A) from T;
        if (groupByExpressions.isEmpty()) {
            return 1;
        }
        List<Double> groupByNdvs = new ArrayList<>();
        for (Expression groupByExpr : groupByExpressions) {
            ColumnStatistic colStats = childStats.findColumnStatistics(groupByExpr);
            if (colStats == null) {
                colStats = ExpressionEstimation.estimate(groupByExpr, childStats);
            }
            if (colStats.isUnKnown()) {
                rowCount = childStats.getRowCount() * DEFAULT_AGGREGATE_RATIO;
                rowCount = Math.max(1, rowCount);
                rowCount = Math.min(rowCount, childStats.getRowCount());
                return rowCount;
            }
            double ndv = colStats.ndv;
            groupByNdvs.add(ndv);
        }
        groupByNdvs.sort(Collections.reverseOrder());

        rowCount = groupByNdvs.get(0);
        for (int groupByIndex = 1; groupByIndex < groupByExpressions.size(); ++groupByIndex) {
            rowCount *= Math.max(1, groupByNdvs.get(groupByIndex) * Math.pow(
                    AGGREGATE_COLUMN_CORRELATION_COEFFICIENT, groupByIndex + 1D));
            if (rowCount > childStats.getRowCount()) {
                rowCount = childStats.getRowCount();
                break;
            }
        }
        rowCount = Math.max(1, rowCount);
        rowCount = Math.min(rowCount, childStats.getRowCount());
        return rowCount;
    }

    /**
     * computeAggregate
     */
    public Statistics computeAggregate(Aggregate<? extends Plan> aggregate, Statistics childStats) {
        List<Expression> groupByExpressions = aggregate.getGroupByExpressions();
        double rowCount = estimateGroupByRowCount(groupByExpressions, childStats);
        Map<Expression, ColumnStatistic> slotToColumnStats = Maps.newHashMap();
        List<NamedExpression> outputExpressions = aggregate.getOutputExpressions();
        // TODO: 1. Estimate the output unit size by the type of corresponding AggregateFunction
        //       2. Handle alias, literal in the output expression list
        for (NamedExpression outputExpression : outputExpressions) {
            ColumnStatistic columnStat = ExpressionEstimation.estimate(outputExpression, childStats);
            Map<Literal, Float> hotValues = columnStat.getHotValues();
            // Hot values from child cannot be propagated through aggregate: aggregation (group by, sum, etc.)
            if (hotValues != null && !hotValues.isEmpty()) {
                ColumnStatisticBuilder builder = new ColumnStatisticBuilder(columnStat);
                builder.setHotValues(null);
                columnStat = builder.build();
            }
            slotToColumnStats.put(outputExpression.toSlot(), columnStat);
        }
        Statistics aggOutputStats = new Statistics(rowCount, 1, slotToColumnStats);
        aggOutputStats.enforceValid();
        return aggOutputStats;
    }

    /**
     * computeRepeat
     */
    public Statistics computeRepeat(Repeat<? extends Plan> repeat, Statistics childStats) {
        Map<Expression, ColumnStatistic> slotIdToColumnStats = childStats.columnStatistics();
        int groupingSetNum = repeat.getGroupingSets().size();
        double rowCount = childStats.getRowCount();
        Map<Expression, ColumnStatistic> columnStatisticMap = slotIdToColumnStats.entrySet()
                .stream().map(kv -> {
                    ColumnStatistic stats = kv.getValue();
                    ColumnStatisticBuilder columnStatisticBuilder = new ColumnStatisticBuilder(stats);
                    columnStatisticBuilder
                            .setDerivedNullCount(stats.numNulls < 0 ? stats.numNulls : stats.numNulls * groupingSetNum,
                                    stats.nullCountUnknown)
                            .setDataSize(stats.dataSize < 0 ? stats.dataSize : stats.dataSize * groupingSetNum);
                    return Pair.of(kv.getKey(), columnStatisticBuilder.build());
                }).collect(Collectors.toMap(Pair::key, Pair::value, (item1, item2) -> item1));
        return new Statistics(rowCount < 0 ? rowCount : rowCount * groupingSetNum, 1, columnStatisticMap);
    }

    /**
     * computeProject
     */
    public Statistics computeProject(Project project, Statistics childStats) {
        List<NamedExpression> projections = project.getProjects();
        Map<Expression, ColumnStatistic> projectionStats = new LinkedHashMap<>(projections.size());
        for (NamedExpression projection : projections) {
            ColumnStatistic columnStatistic = ExpressionEstimation.estimate(projection, childStats);
            projectionStats.putIfAbsent(projection.toSlot(), columnStatistic);
        }
        Statistics result = new Statistics(childStats.getRowCount(),
                childStats.getWidthInJoinCluster(), projectionStats);
        if (childStats.hasUnknownSnapshotRowCount()) {
            result.markUnknownSnapshotRowCount();
        }
        if (childStats.arePartitionPredicatesApplied()) {
            result.setPartitionPredicatesApplied(true);
            result.setDeltaRowCount(childStats.getDeltaRowCount());
        }
        return result;
    }

    /**
     * computeOneRowRelation
     */
    public Statistics computeOneRowRelation(List<NamedExpression> projects) {
        Map<Expression, ColumnStatistic> columnStatsMap = projects.stream()
                .map(project -> {
                    ColumnStatistic statistic = new ColumnStatisticBuilder().setNdv(1).build();
                    // TODO: compute the literal size
                    return Pair.of(project.toSlot(), statistic);
                })
                .collect(Collectors.toMap(Pair::key, Pair::value, (item1, item2) -> item1));
        int rowCount = 1;
        return new Statistics(rowCount, 1, columnStatsMap);
    }

    /**
     * computeEmptyRelation
     */
    public Statistics computeEmptyRelation(EmptyRelation emptyRelation) {
        Map<Expression, ColumnStatistic> columnStatsMap = emptyRelation.getProjects()
                .stream()
                .map(project -> {
                    ColumnStatisticBuilder columnStat = new ColumnStatisticBuilder()
                            .setNdv(0)
                            .setNumNulls(0)
                            .setAvgSizeByte(0);
                    return Pair.of(project.toSlot(), columnStat.build());
                })
                .collect(Collectors.toMap(Pair::key, Pair::value, (item1, item2) -> item1));
        int rowCount = 0;
        return new Statistics(rowCount, 1, columnStatsMap);
    }

    /**
     * computeRecursiveCte
     */
    public Statistics computeRecursiveCte(RecursiveCte recursiveCte, List<Statistics> childStats) {
        // similar as computeUnion
        List<SlotReference> head;
        Statistics headStats;
        List<List<SlotReference>> childOutputs = Lists.newArrayList(recursiveCte.getRegularChildrenOutputs());

        head = childOutputs.get(0);
        headStats = new StatisticsBuilder(childStats.get(0)).build();

        StatisticsBuilder statisticsBuilder = new StatisticsBuilder();
        List<NamedExpression> unionOutput = recursiveCte.getOutputs();
        double unionRowCount = childStats.stream().mapToDouble(Statistics::getRowCount).sum();
        statisticsBuilder.setRowCount(unionRowCount);

        for (int i = 0; i < head.size(); i++) {
            Slot headSlot = head.get(i);
            ColumnStatisticBuilder colStatsBuilder = new ColumnStatisticBuilder(
                    headStats.findColumnStatistics(headSlot));
            for (int j = 1; j < childOutputs.size(); j++) {
                Slot slot = childOutputs.get(j).get(i);
                ColumnStatistic rightStatistic = childStats.get(j).findColumnStatistics(slot);
                double rightRowCount = childStats.get(j).getRowCount();
                colStatsBuilder = unionColumn(colStatsBuilder,
                        headStats.getRowCount(), rightStatistic, rightRowCount, headSlot.getDataType());
            }

            //update hot values
            Map<Literal, Float> unionHotValues = new HashMap<>();
            for (int j = 0; j < childOutputs.size(); j++) {
                Slot slot = childOutputs.get(j).get(i);
                ColumnStatistic slotStats = childStats.get(j).findColumnStatistics(slot);
                if (slotStats.getHotValues() != null) {
                    for (Map.Entry<Literal, Float> entry : slotStats.getHotValues().entrySet()) {
                        Float value = unionHotValues.get(entry.getKey());
                        if (value == null) {
                            unionHotValues.put(entry.getKey(),
                                    (float) (entry.getValue() * childStats.get(j).getRowCount()));
                        } else {
                            unionHotValues.put(entry.getKey(),
                                    (float) (value + entry.getValue() * childStats.get(j).getRowCount()));
                        }
                    }
                }
            }

            int maxHotValueCount = SessionVariable.getHotValueCollectCount();
            Map<Literal, Float> resultHotValues = new LinkedHashMap<>();
            unionHotValues.entrySet().stream()
                    .sorted((a, b) -> Float.compare(b.getValue(), a.getValue()))
                    .limit(maxHotValueCount)
                    .forEach(e -> resultHotValues.put(e.getKey(), (float) (e.getValue() / unionRowCount)));
            if (!resultHotValues.isEmpty()) {
                colStatsBuilder.setHotValues(resultHotValues);
            }
            statisticsBuilder.putColumnStatistics(unionOutput.get(i), colStatsBuilder.build());
        }

        return statisticsBuilder.setWidthInJoinCluster(1).build();
    }

    /**
     * computeUnion
     */
    public Statistics computeUnion(Union union, List<Statistics> childStats) {
        // TODO: refactor this for one row relation
        List<SlotReference> head;
        Statistics headStats;
        List<List<SlotReference>> childOutputs = Lists.newArrayList(union.getRegularChildrenOutputs());

        if (!union.getConstantExprsList().isEmpty()) {
            childOutputs.addAll(union.getConstantExprsList().stream()
                    .map(l -> l.stream().map(NamedExpression::toSlot)
                            .map(SlotReference.class::cast)
                            .collect(Collectors.toList()))
                    .collect(Collectors.toList()));
            childStats.addAll(union.getConstantExprsList().stream()
                    .map(this::computeOneRowRelation)
                    .collect(Collectors.toList()));
        }

        head = childOutputs.get(0);
        headStats = new StatisticsBuilder(childStats.get(0)).build();

        StatisticsBuilder statisticsBuilder = new StatisticsBuilder();
        List<NamedExpression> unionOutput = union.getOutputs();
        double unionRowCount = childStats.stream().mapToDouble(Statistics::getRowCount).sum();
        statisticsBuilder.setRowCount(unionRowCount);

        for (int i = 0; i < head.size(); i++) {
            Slot headSlot = head.get(i);
            ColumnStatisticBuilder colStatsBuilder = new ColumnStatisticBuilder(
                    headStats.findColumnStatistics(headSlot));
            for (int j = 1; j < childOutputs.size(); j++) {
                Slot slot = childOutputs.get(j).get(i);
                ColumnStatistic rightStatistic = childStats.get(j).findColumnStatistics(slot);
                double rightRowCount = childStats.get(j).getRowCount();
                colStatsBuilder = unionColumn(colStatsBuilder,
                        headStats.getRowCount(), rightStatistic, rightRowCount, headSlot.getDataType());
            }

            //update hot values
            Map<Literal, Float> unionHotValues = new HashMap<>();
            for (int j = 0; j < childOutputs.size(); j++) {
                Slot slot = childOutputs.get(j).get(i);
                ColumnStatistic slotStats = childStats.get(j).findColumnStatistics(slot);
                if (slotStats.getHotValues() != null) {
                    for (Map.Entry<Literal, Float> entry : slotStats.getHotValues().entrySet()) {
                        Float value = unionHotValues.get(entry.getKey());
                        if (value == null) {
                            unionHotValues.put(entry.getKey(),
                                    (float) (entry.getValue() * childStats.get(j).getRowCount()));
                        } else {
                            unionHotValues.put(entry.getKey(),
                                    (float) (value + entry.getValue() * childStats.get(j).getRowCount()));
                        }
                    }
                }
            }

            int maxHotValueCount = SessionVariable.getHotValueCollectCount();
            if (maxHotValueCount <= 0) {
                maxHotValueCount = 10;
            }
            Map<Literal, Float> resultHotValues = new LinkedHashMap<>();
            unionHotValues.entrySet().stream()
                    .sorted((a, b) -> Float.compare(b.getValue(), a.getValue()))
                    .limit(maxHotValueCount)
                    .forEach(e -> resultHotValues.put(e.getKey(), (float) (e.getValue() / unionRowCount)));
            if (!resultHotValues.isEmpty()) {
                colStatsBuilder.setHotValues(resultHotValues);
            }
            statisticsBuilder.putColumnStatistics(unionOutput.get(i), colStatsBuilder.build());
        }

        return statisticsBuilder.setWidthInJoinCluster(1).build();
    }

    /**
     * computeExcept
     */
    public Statistics computeExcept(SetOperation setOperation, Statistics leftStats) {
        List<NamedExpression> operatorOutput = setOperation.getOutputs();
        List<SlotReference> childSlots = setOperation.getRegularChildOutput(0);
        StatisticsBuilder statisticsBuilder = new StatisticsBuilder();
        for (int i = 0; i < operatorOutput.size(); i++) {
            ColumnStatistic columnStatistic = leftStats.findColumnStatistics(childSlots.get(i));
            statisticsBuilder.putColumnStatistics(operatorOutput.get(i), columnStatistic);
        }
        statisticsBuilder.setRowCount(leftStats.getRowCount());
        return statisticsBuilder.setWidthInJoinCluster(1).build();
    }

    /**
     * computeIntersect
     */
    public Statistics computeIntersect(SetOperation setOperation, List<Statistics> childrenStats) {
        Statistics leftChildStats = childrenStats.get(0);
        Preconditions.checkArgument(leftChildStats != null, "Intersect: " + setOperation
                + " child stats is null");
        double rowCount = leftChildStats.getRowCount();
        for (int i = 1; i < setOperation.getArity(); ++i) {
            rowCount = Math.min(rowCount, childrenStats.get(i).getRowCount());
        }
        double minProd = Double.POSITIVE_INFINITY;
        for (Statistics childStats : childrenStats) {
            double prod = 1.0;
            for (ColumnStatistic columnStatistic : childStats.columnStatistics().values()) {
                prod *= columnStatistic.ndv;
            }
            if (minProd < prod) {
                minProd = prod;
            }
        }
        rowCount = Math.min(rowCount, minProd);
        List<NamedExpression> outputs = setOperation.getOutputs();
        List<SlotReference> leftChildOutputs = setOperation.getRegularChildOutput(0);
        for (int i = 0; i < outputs.size(); i++) {
            leftChildStats.addColumnStats(outputs.get(i),
                    leftChildStats.findColumnStatistics(leftChildOutputs.get(i)));
        }
        return new StatisticsBuilder(leftChildStats.withRowCountAndEnforceValid(rowCount))
                .setWidthInJoinCluster(1).build();
    }

    /**
     * computeGenerate
     */
    public Statistics computeGenerate(Generate generate, Statistics inputStats) {
        int statsFactor = ConnectContext.get().getSessionVariable().generateStatsFactor;
        double count = inputStats.getRowCount() * generate.getGeneratorOutput().size() * statsFactor;
        Map<Expression, ColumnStatistic> columnStatsMap = Maps.newHashMap();
        for (Map.Entry<Expression, ColumnStatistic> entry : inputStats.columnStatistics().entrySet()) {
            ColumnStatistic columnStatistic = new ColumnStatisticBuilder(entry.getValue()).build();
            columnStatsMap.put(entry.getKey(), columnStatistic);
        }
        for (Slot output : generate.getGeneratorOutput()) {
            ColumnStatistic columnStatistic = new ColumnStatisticBuilder()
                    .setMinValue(Double.NEGATIVE_INFINITY)
                    .setMaxValue(Double.POSITIVE_INFINITY)
                    .setNdv(count)
                    .setNumNulls(0)
                    .setAvgSizeByte(output.getDataType().width())
                    .build();
            columnStatsMap.put(output, columnStatistic);
        }
        return new Statistics(count, 1, columnStatsMap);
    }

    /**
     * computeWindow
     */
    public Statistics computeWindow(Window windowOperator, Statistics childStats) {
        Map<Expression, ColumnStatistic> childColumnStats = childStats.columnStatistics();
        Map<Expression, ColumnStatistic> columnStatisticMap = windowOperator.getWindowExpressions().stream()
                .map(expr -> {
                    Preconditions.checkArgument(expr instanceof Alias
                                    && expr.child(0) instanceof WindowExpression,
                            "need WindowExpression, but we meet " + expr);
                    WindowExpression windExpr = (WindowExpression) expr.child(0);
                    ColumnStatisticBuilder colStatsBuilder = new ColumnStatisticBuilder();
                    colStatsBuilder.setOriginal(null);

                    Double partitionCount = windExpr.getPartitionKeys().stream().map(key -> {
                        ColumnStatistic keyStats = childStats.findColumnStatistics(key);
                        if (keyStats == null) {
                            keyStats = new ExpressionEstimation().visit(key, childStats);
                        }
                        return keyStats;
                    })
                            .filter(columnStatistic -> !columnStatistic.isUnKnown)
                            .map(colStats -> colStats.ndv).max(Double::compare)
                            .orElseGet(() -> -1.0);

                    if (partitionCount == -1.0) {
                        // partition key stats are all unknown
                        colStatsBuilder.setNdv(1)
                                .setMinValue(Double.NEGATIVE_INFINITY)
                                .setMaxValue(Double.POSITIVE_INFINITY);
                    } else {
                        partitionCount = Math.max(1, partitionCount);
                        if (windExpr.getFunction() instanceof AggregateFunction) {
                            if (windExpr.getFunction() instanceof Count) {
                                colStatsBuilder.setNdv(1)
                                        .setMinValue(0)
                                        .setMinExpr(new IntLiteral(0))
                                        .setMaxValue(childStats.getRowCount())
                                        .setMaxExpr(new IntLiteral((long) childStats.getRowCount()));
                            } else if (windExpr.getFunction() instanceof Min
                                    || windExpr.getFunction() instanceof Max) {
                                Expression minmaxChild = windExpr.getFunction().child(0);
                                ColumnStatistic minChildStats = new ExpressionEstimation()
                                        .visit(minmaxChild, childStats);
                                colStatsBuilder.setNdv(1)
                                        .setMinValue(minChildStats.minValue)
                                        .setMinExpr(minChildStats.minExpr)
                                        .setMaxValue(minChildStats.maxValue)
                                        .setMaxExpr(minChildStats.maxExpr);
                            } else {
                                // sum/avg
                                colStatsBuilder.setNdv(1).setMinValue(Double.NEGATIVE_INFINITY)
                                        .setMaxValue(Double.POSITIVE_INFINITY);
                            }
                        } else {
                            // rank/dense_rank/row_num ...
                            colStatsBuilder.setNdv(childStats.getRowCount() / partitionCount)
                                    .setMinValue(0)
                                    .setMinExpr(new IntLiteral(0))
                                    .setMaxValue(childStats.getRowCount())
                                    .setMaxExpr(new IntLiteral((long) childStats.getRowCount()));
                        }
                    }
                    return Pair.of(expr.toSlot(), colStatsBuilder.build());
                }).collect(Collectors.toMap(Pair::key, Pair::value, (item1, item2) -> item1));
        columnStatisticMap.putAll(childColumnStats);
        return new Statistics(childStats.getRowCount(), 1, columnStatisticMap).cleanHotValues().build();
    }

    private ColumnStatisticBuilder unionColumn(ColumnStatisticBuilder leftStatsBuilder,
            double leftRowCount, ColumnStatistic rightStats,
            double rightRowCount, DataType dataType) {
        if (leftStatsBuilder.isUnknown() || rightStats.isUnKnown()) {
            return leftStatsBuilder;
        }
        ColumnStatisticBuilder columnStatisticBuilder = new ColumnStatisticBuilder();
        columnStatisticBuilder.setMaxValue(Math.max(leftStatsBuilder.getMaxValue(), rightStats.maxValue));
        columnStatisticBuilder.setMinValue(Math.min(leftStatsBuilder.getMinValue(), rightStats.minValue));
        StatisticRange leftRange = StatisticRange.from(leftStatsBuilder.build(), dataType);
        StatisticRange rightRange = StatisticRange.from(rightStats, dataType);
        StatisticRange newRange = leftRange.union(rightRange);
        double newRowCount = leftRowCount + rightRowCount;
        // UNION inputs are disjoint. Apply the fallback only to the side without a null estimate.
        double leftNulls = leftStatsBuilder.getNumNulls();
        double rightNulls = rightStats.numNulls;
        if (leftStatsBuilder.isNullCountUnknown() && leftNulls == 0) {
            leftNulls = leftRowCount * FilterEstimation.DEFAULT_ISNULL_SELECTIVITY;
        }
        if (rightStats.nullCountUnknown && rightNulls == 0) {
            rightNulls = rightRowCount * FilterEstimation.DEFAULT_ISNULL_SELECTIVITY;
        }
        double leftSize = (leftRowCount - leftNulls) * leftStatsBuilder.getAvgSizeByte();
        double rightSize = (rightRowCount - rightNulls) * rightStats.avgSizeByte;
        double newNullFraction = (leftNulls + rightNulls) / StatsMathUtil.maxNonNaN(1, newRowCount);
        double newNonNullRowCount = newRowCount * (1 - newNullFraction);

        double newAverageRowSize = newNonNullRowCount == 0 ? 0 : (leftSize + rightSize) / newNonNullRowCount;
        columnStatisticBuilder.setMinValue(newRange.getLow())
                .setMaxValue(newRange.getHigh())
                .setNdv(newRange.getDistinctValues())
                .setDerivedNullCount(leftNulls + rightNulls,
                        leftStatsBuilder.isNullCountUnknown() || rightStats.nullCountUnknown)
                .setAvgSizeByte(newAverageRowSize);
        return columnStatisticBuilder;
    }

    @Override
    public Statistics visitLogicalCTEProducer(LogicalCTEProducer<? extends Plan> cteProducer, Void context) {
        StatisticsBuilder builder = new StatisticsBuilder(groupExpression.childStatistics(0));
        Statistics statistics = builder.setWidthInJoinCluster(1).build();
        cteIdToStats.put(cteProducer.getCteId(), statistics);
        return statistics;
    }

    @Override
    public Statistics visitLogicalCTEConsumer(LogicalCTEConsumer cteConsumer, Void context) {
        CTEId cteId = cteConsumer.getCteId();
        cascadesContext.addCTEConsumerGroup(cteConsumer.getCteId(), groupExpression.getOwnerGroup(),
                cteConsumer.getProducerToConsumerOutputMap());
        Statistics prodStats = cteIdToStats.get(cteId);
        Preconditions.checkArgument(prodStats != null, String.format("Stats for CTE: %s not found", cteId));
        Statistics consumerStats = new Statistics(prodStats.getRowCount(), 1, new HashMap<>());
        for (Slot slot : cteConsumer.getOutput()) {
            Slot prodSlot = cteConsumer.getProducerSlot(slot);
            ColumnStatistic colStats = prodStats.columnStatistics().get(prodSlot);
            if (colStats == null) {
                continue;
            }
            consumerStats.addColumnStats(slot, colStats);
        }
        return consumerStats;
    }

    @Override
    public Statistics visitLogicalCTEAnchor(LogicalCTEAnchor<? extends Plan, ? extends Plan> cteAnchor, Void context) {
        return groupExpression.childStatistics(1);
    }

    @Override
    public Statistics visitPhysicalCTEProducer(PhysicalCTEProducer<? extends Plan> cteProducer,
            Void context) {
        Statistics statistics = new StatisticsBuilder(groupExpression.childStatistics(0))
                .setWidthInJoinCluster(1).build();
        cteIdToStats.put(cteProducer.getCteId(), statistics);
        cascadesContext.updateConsumerStats(cteProducer.getCteId(), statistics);
        return statistics;
    }

    @Override
    public Statistics visitPhysicalCTEConsumer(PhysicalCTEConsumer cteConsumer, Void context) {
        cascadesContext.addCTEConsumerGroup(cteConsumer.getCteId(), groupExpression.getOwnerGroup(),
                cteConsumer.getProducerToConsumerSlotMap());
        CTEId cteId = cteConsumer.getCteId();
        Statistics prodStats = cteIdToStats.get(cteId);
        if (prodStats == null) {
            prodStats = groupExpression.getOwnerGroup().getStatistics();
        }
        Preconditions.checkArgument(prodStats != null, String.format("Stats for CTE: %s not found", cteId));
        Statistics consumerStats = new Statistics(prodStats.getRowCount(), 1, new HashMap<>());
        for (Slot slot : cteConsumer.getOutput()) {
            Slot prodSlot = cteConsumer.getProducerSlot(slot);
            ColumnStatistic colStats = prodStats.columnStatistics().get(prodSlot);
            if (colStats == null) {
                continue;
            }
            consumerStats.addColumnStats(slot, colStats);
        }
        return consumerStats;
    }

    @Override
    public Statistics visitPhysicalCTEAnchor(
            PhysicalCTEAnchor<? extends Plan, ? extends Plan> cteAnchor, Void context) {
        return groupExpression.childStatistics(1);
    }
}
