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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.AbstractPlan;
import org.apache.doris.nereids.trees.plans.GroupPlan;
import org.apache.doris.nereids.trees.plans.PlanNodeAndHash;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.algebra.Filter;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFilter;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.statistics.hbo.InputTableStatisticsInfo;
import org.apache.doris.statistics.hbo.PlanStatistics;
import org.apache.doris.statistics.hbo.PlanStatisticsMatchStrategy;
import org.apache.doris.statistics.hbo.PlanStatisticsWithInputInfo;
import org.apache.doris.statistics.hbo.RecentRunsPlanStatistics;
import org.apache.doris.statistics.hbo.RecentRunsPlanStatisticsEntry;
import org.apache.doris.statistics.hbo.ScanPlanStatistics;
import org.apache.doris.thrift.TPlanNodeRuntimeStatsItem;

import com.google.common.collect.ImmutableList;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Hbo utils.
 */
public class HboUtils {
    private static final Logger LOG = LogManager.getLogger(HboUtils.class);

    /**
     * Get accurate stats index
     * @param recentRunsPlanStatistics recentRunsPlanStatistics
     * @param inputTableStatistics inputTableStatistics
     * @param rfSafeThreshold rfSafeThreshold
     * @param isEnableHboNonStrictMatchingMode isEnableHboNonStrictMatchingMode
     * @param strategy match strategy
     * @return accurate stats index
     */
    public static Optional<Integer> getAccurateStatsIndex(
            RecentRunsPlanStatistics recentRunsPlanStatistics,
            List<PlanStatistics> inputTableStatistics, double rfSafeThreshold,
            boolean isEnableHboNonStrictMatchingMode, PlanStatisticsMatchStrategy strategy) {
        List<RecentRunsPlanStatisticsEntry> recentRunsStatistics = recentRunsPlanStatistics.getRecentRunsStatistics();
        if (recentRunsStatistics.isEmpty()) {
            return Optional.empty();
        }

        for (int recentRunsIndex = 0; recentRunsIndex < recentRunsStatistics.size(); ++recentRunsIndex) {
            if (inputTableStatistics.size() != recentRunsStatistics.get(recentRunsIndex)
                    .getInputTableStatistics().size()) {
                continue;
            }
            boolean accurateMatch = true;
            for (int inputTableIndex = 0; accurateMatch
                    && inputTableIndex < inputTableStatistics.size(); ++inputTableIndex) {
                ScanPlanStatistics curInputStatistics = (ScanPlanStatistics) inputTableStatistics.get(inputTableIndex);
                ScanPlanStatistics historicalInputStatistics =
                        (ScanPlanStatistics) recentRunsStatistics.get(recentRunsIndex)
                                .getInputTableStatistics().get(inputTableIndex);
                boolean isRFSafe = historicalInputStatistics.isRuntimeFilterSafeNode(rfSafeThreshold);
                if (!isRFSafe) {
                    accurateMatch = false;
                } else if (!curInputStatistics.isPartitionedTable()
                        && !historicalInputStatistics.isPartitionedTable()) {
                    accurateMatch = canAccurateMatchForNonPartitionTable(curInputStatistics,
                            historicalInputStatistics, strategy);
                } else if (curInputStatistics.isPartitionedTable()
                        && historicalInputStatistics.isPartitionedTable()) {
                    // find the first full matching entry in recentRunEntries
                    accurateMatch = canAccurateMatchForPartitionTable(curInputStatistics,
                            historicalInputStatistics, isEnableHboNonStrictMatchingMode, strategy);
                } else {
                    throw new RuntimeException("unexpected state during hbo input table stats matching");
                }
            }
            if (accurateMatch) {
                return Optional.of(recentRunsIndex);
            }
        }
        return Optional.empty();
    }

    /**
     * Can accurate match for Non-Partition table
     * @param currentInputStatistics currentInputStatistics
     * @param recentRunsInputStatistics recentRunsInputStatistics
     * @return can accurate match for Non-Partition table.
     */
    public static boolean canAccurateMatchForNonPartitionTable(ScanPlanStatistics currentInputStatistics,
            ScanPlanStatistics recentRunsInputStatistics, PlanStatisticsMatchStrategy strategy) {
        boolean hasSameOtherPredicate = currentInputStatistics.hasSameOtherPredicates(recentRunsInputStatistics);
        if (strategy.equals(PlanStatisticsMatchStrategy.OTHER_ONLY_MATCH)
                || strategy.equals(PlanStatisticsMatchStrategy.FULL_MATCH)
                || strategy.equals(PlanStatisticsMatchStrategy.PARTITION_AND_OTHER_MATCH)) {
            return hasSameOtherPredicate;
        } else {
            return false;
        }
    }

    /**
     * Can accurate match for partition table
     * @param currentInputStatistics currentInputStatistics
     * @param recentRunsInputStatistics historicalInputStatistics
     * @param strategy strategy
     * @return can accurate match for partition table
     */
    public static boolean canAccurateMatchForPartitionTable(ScanPlanStatistics currentInputStatistics,
            ScanPlanStatistics recentRunsInputStatistics, boolean isEnableHboNonStrictMatchingMode,
            PlanStatisticsMatchStrategy strategy) {
        // For partition table, must ensure
        // 1. the pruned partition is the same
        // 2. partition column predicate is the exactly same(for single value partition it is not special,
        // but for range partition, although the select partition id is the same, but the partition column
        // filter may not be the same, which may have impact on the hbo cache matching)
        // 3. the other predicate with the constant is the same
        boolean hasSamePartition = currentInputStatistics.hasSamePartitionId(recentRunsInputStatistics);
        boolean hasSamePartitionColumnPredicate = currentInputStatistics
                .hasSamePartitionColumnPredicates(recentRunsInputStatistics);
        boolean hasSameOtherPredicate = currentInputStatistics.hasSameOtherPredicates(recentRunsInputStatistics);
        //boolean hasSimilarStats = true;
        //hasSimilarStats = similarStats(currentInputStatistics.getOutputRows(),
        // recentRunsInputStatistics.getOutputRows(), rowThreshold);
        if (strategy.equals(PlanStatisticsMatchStrategy.FULL_MATCH)) {
            return hasSamePartition && hasSamePartitionColumnPredicate && hasSameOtherPredicate;
        } else if (strategy.equals(PlanStatisticsMatchStrategy.PARTITION_AND_OTHER_MATCH)) {
            return hasSamePartition && hasSameOtherPredicate/* && hasSimilarStats*/;
        } else if (isEnableHboNonStrictMatchingMode
                && strategy.equals(PlanStatisticsMatchStrategy.PARTITION_ONLY_MATCH)) {
            return hasSamePartition;
        //} else if (needMatchSelectedPartition && needMatchPartitionColumnPredicate && !needMatchOtherPredicate) {
        //    return hasSamePartition && hasSamePartitionColumnPredicate && hasSimilarStats;
        //} else if (needMatchSelectedPartition && !needMatchPartitionColumnPredicate && !needMatchOtherPredicate) {
        //    return hasSamePartition && hasSimilarStats;
        } else {
            return false;
        }
    }

    /**
     * Get similar stats index
     * @param recentRunsPlanStatistics recentRunsPlanStatistics
     * @param inputTableStatistics inputTableStatistics
     * @param rowThreshold rowThreshold
     * @param hboRfSafeThreshold hboRfSafeThreshold
     * @return similar StatsIndex
     */
    public static Optional<Integer> getSimilarStatsIndex(
            RecentRunsPlanStatistics recentRunsPlanStatistics,
            List<PlanStatistics> inputTableStatistics,
            double rowThreshold, double hboRfSafeThreshold) {
        List<RecentRunsPlanStatisticsEntry> recentRunsStatistics = recentRunsPlanStatistics.getRecentRunsStatistics();
        if (recentRunsStatistics.isEmpty()) {
            return Optional.empty();
        }

        for (int recentRunsIndex = 0; recentRunsIndex < recentRunsStatistics.size(); ++recentRunsIndex) {
            if (inputTableStatistics.size() != recentRunsStatistics.get(recentRunsIndex)
                    .getInputTableStatistics().size()) {
                continue;
            }
            boolean rowSimilarity = true;
            for (int inputTablesIndex = 0; rowSimilarity
                    && inputTablesIndex < inputTableStatistics.size(); ++inputTablesIndex) {
                PlanStatistics currentInputStatistics = inputTableStatistics.get(inputTablesIndex);
                PlanStatistics historicalInputStatistics = recentRunsStatistics.get(recentRunsIndex)
                        .getInputTableStatistics().get(inputTablesIndex);
                // check if rf safe
                boolean isRFSafe = historicalInputStatistics.isRuntimeFilterSafeNode(hboRfSafeThreshold);
                if (!isRFSafe) {
                    rowSimilarity = false;
                } else {
                    rowSimilarity = similarStats(currentInputStatistics.getOutputRows(),
                            historicalInputStatistics.getOutputRows(), rowThreshold);
                }
            }
            if (rowSimilarity) {
                return Optional.of(recentRunsIndex);
            }
        }
        return Optional.empty();
    }

    /**
     * similarStats
     * @param stats1 stats1
     * @param stats2 stats2
     * @param threshold threshold
     * @return similar Stats
     */
    public static boolean similarStats(double stats1, double stats2, double threshold) {
        if (Double.isNaN(stats1) && Double.isNaN(stats2)) {
            return true;
        }
        return stats1 >= (1 - threshold) * stats2 && stats1 <= (1 + threshold) * stats2;
    }

    /**
     * Get matched hbo plan stats. entry.
     * @param recentHboPlanStatistics recentHboPlanStatistics
     * @param inputTableStatistics inputTableStatistics
     * @param hboRfSafeThreshold hboRfSafeThreshold
     * @param isEnableHboNonStrictMatchingMode isEnableHboNonStrictMatchingMode
     * @return matched hbo plan stats. entry.
     */
    public static Optional<RecentRunsPlanStatisticsEntry> getMatchedHboPlanStatisticsEntry(
            RecentRunsPlanStatistics recentHboPlanStatistics,
            List<PlanStatistics> inputTableStatistics,
            double hboRfSafeThreshold,
            boolean isEnableHboNonStrictMatchingMode) {
        List<RecentRunsPlanStatisticsEntry> recentRunsStatistics = recentHboPlanStatistics.getRecentRunsStatistics();
        if (recentRunsStatistics.isEmpty()) {
            return Optional.empty();
        }

        // TODO: if only non-partition table exists, the following steps may be redundant.
        // MATCH 1: PlanStatisticsMatchStrategy.FULL_MATCH
        Optional<Integer> accurateStatsIndex = HboUtils.getAccurateStatsIndex(
                recentHboPlanStatistics, inputTableStatistics, hboRfSafeThreshold,
                isEnableHboNonStrictMatchingMode, PlanStatisticsMatchStrategy.FULL_MATCH);
        if (accurateStatsIndex.isPresent()) {
            return Optional.of(recentRunsStatistics.get(accurateStatsIndex.get()));
        }

        // MATCH 2: PlanStatisticsMatchStrategy.PARTITION_AND_OTHER_MATCH
        Optional<Integer> accurateStatsMatchPartitionIdAndOtherPredicateIndex = HboUtils.getAccurateStatsIndex(
                recentHboPlanStatistics, inputTableStatistics, hboRfSafeThreshold,
                isEnableHboNonStrictMatchingMode, PlanStatisticsMatchStrategy.PARTITION_AND_OTHER_MATCH);
        if (accurateStatsMatchPartitionIdAndOtherPredicateIndex.isPresent()) {
            return Optional.of(recentRunsStatistics.get(accurateStatsMatchPartitionIdAndOtherPredicateIndex.get()));
        }

        // MATCH 3: PlanStatisticsMatchStrategy.PARTITION_ONLY_MATCH
        if (isEnableHboNonStrictMatchingMode) {
            Optional<Integer> accurateStatsOnlyMatchPartitionIdIndex
                    = HboUtils.getAccurateStatsIndex(
                    recentHboPlanStatistics, inputTableStatistics, hboRfSafeThreshold,
                    true, PlanStatisticsMatchStrategy.PARTITION_ONLY_MATCH);
            if (accurateStatsOnlyMatchPartitionIdIndex.isPresent()) {
                return Optional.of(recentRunsStatistics.get(accurateStatsOnlyMatchPartitionIdIndex.get()));
            }

            // MATCH 4: TODO: this option is actually useless since the inputTableStatistics is not exactly
            // the current input, but actually a mocked one with the non-current row count.
            //Optional<Integer> similarStatsIndex = HboUtils.getSimilarStatsIndex(
            //        recentHboPlanStatistics, inputTableStatistics, historyMatchingThreshold, hboRfSafeThreshold);
            //if (similarStatsIndex.isPresent()) {
            //    return Optional.of(recentRunsStatistics.get(similarStatsIndex.get()));
            //}
        }
        return Optional.empty();
    }

    /**
     * Get the hbo lookup key of a plan node: the simplified group struct-info fingerprint.
     * <p>Empty result means the node has no usable fingerprint (no group back reference /
     * unsupported struct info): the caller should treat it as an hbo cache miss.
     */
    public static Optional<PlanNodeAndHash> getHboPlanNodeAndHash(AbstractPlan planNode) {
        return getHboPlanNodeAndHash(planNode, GroupStructInfo.LiteralMode.WITH_LITERAL);
    }

    /**
     * Get the hbo lookup key of a plan node in the given literal mode (see
     * {@link GroupStructInfo.LiteralMode}): {@code WITH_LITERAL} for the form which keeps the
     * constants (the exact filter form, and the literal carrying key of a join / aggregation root
     * since it is printed and looked up as well), {@code NO_LITERAL} for the constant agnostic form
     * of every root.
     */
    public static Optional<PlanNodeAndHash> getHboPlanNodeAndHash(AbstractPlan planNode,
            GroupStructInfo.LiteralMode mode) {
        return getHboPlanNodeAndHash(planNode, mode, null);
    }

    static Optional<PlanNodeAndHash> getHboPlanNodeAndHash(AbstractPlan planNode,
            GroupStructInfo.LiteralMode mode, GroupStructInfo.ConditionKeyCache cache) {
        Optional<String> fingerprint = GroupStructInfo.fingerprintOfPlanNode(planNode, mode, cache);
        return fingerprint.map(hash -> new PlanNodeAndHash(planNode, Optional.of(hash)));
    }

    private static Optional<List<PlanStatistics>> getFilterAdjustedInputTableStatistics(
            List<PlanStatistics> currentInputTableStatistics, ConnectContext connectContext) {
        ImmutableList.Builder<PlanStatistics> outputTableStatisticsBuilder = ImmutableList.builder();
        HboPlanStatisticsManager hboManager = Env.getCurrentEnv().getHboPlanStatisticsManager();
        HboPlanInfoProvider planInfoProvider = hboManager.getHboPlanInfoProvider();

        if (planInfoProvider != null) {
            String queryId = DebugUtil.printId(connectContext.queryId());
            Map<RelationId, Set<Expression>> scanToFilterMap = planInfoProvider.getScanToFilterMap(queryId);
            // the alignment is recorded while the scan filters are collected (that is, before the
            // optimizer runs); the plan map is only a fallback for a query which recorded none
            Map<RelationId, Long> currentTableIds = planInfoProvider.getRelationTableIds(queryId);
            if (currentTableIds.isEmpty()) {
                currentTableIds = currentTableIdsByRelation(queryId, planInfoProvider);
            }
            if (!currentTableIds.isEmpty()
                    && !sameTablesByRelation(currentTableIds, currentInputTableStatistics)) {
                // a relation id is a position in the plan, so a query which writes the same key with the
                // tables bound in the other order reuses these positions for other tables: the filters of
                // that query must not be taken for the entry's scans (see sameTablesByRelation)
                return Optional.empty();
            }
            // here allows scanToFilterMap is empty when no filter on the scan and upper plan node
            // can also reuse the recent run's plan stats. info.
            for (PlanStatistics inputTableStatistics : currentInputTableStatistics) {
                PhysicalOlapScan tableScan = ((ScanPlanStatistics) inputTableStatistics).getScan();
                Set<Expression> tableFilterSet = scanToFilterMap.get(tableScan.getRelationId());
                ScanPlanStatistics newInputPlanStatistics = new ScanPlanStatistics(inputTableStatistics, tableScan,
                        tableFilterSet, tableScan.getTable().isPartitionedTable(),
                        tableScan.getTable().getPartitionInfo(),
                        tableScan.getSelectedPartitionIds());
                outputTableStatisticsBuilder.add(newInputPlanStatistics);
            }
        }
        return Optional.of(outputTableStatisticsBuilder.build());
    }

    /** The table each relation id of the current plan is bound to. */
    private static Map<RelationId, Long> currentTableIdsByRelation(String queryId,
            HboPlanInfoProvider planInfoProvider) {
        Map<RelationId, Long> tableIds = new HashMap<>();
        for (PhysicalPlan plan : planInfoProvider.getIdToPlanMap(queryId).values()) {
            if (plan instanceof PhysicalOlapScan) {
                PhysicalOlapScan scan = (PhysicalOlapScan) plan;
                tableIds.put(scan.getRelationId(), scan.getTable().getId());
            }
        }
        return tableIds;
    }

    /**
     * Whether every scan of a recorded entry is bound to the same table in the current plan.
     *
     * <p>A relation id is a position in the plan, and a slot reference is compared by its expression id
     * only (see {@code SlotReference#equals}), so a query which writes the tables of a key in the other
     * order binds the same positions to opposite tables: its predicates would be read as the entry's, and
     * the learned row count of a run with a different filter would be applied to it. The comparison uses
     * the id of the table, which no alias, position or name of a query changes. A scan the collector did
     * not see (it records the relations while the filters of the query are collected) cannot be
     * compared and does not reject the entry on its own.
     */
    static boolean sameTablesByRelation(Map<RelationId, Long> currentTableIds,
            List<PlanStatistics> recordedInputTableStatistics) {
        for (PlanStatistics recorded : recordedInputTableStatistics) {
            if (!(recorded instanceof ScanPlanStatistics)) {
                continue;
            }
            PhysicalOlapScan recordedScan = ((ScanPlanStatistics) recorded).getScan();
            if (recordedScan == null || recordedScan.getTable() == null) {
                continue;
            }
            Long currentTableId = currentTableIds.get(recordedScan.getRelationId());
            if (currentTableId != null && currentTableId != recordedScan.getTable().getId()) {
                return false;
            }
        }
        return true;
    }

    /**
     * getMatchedPlanStatistics
     * @param planStatistics planStatistics
     * @param connectContext connectContext
     * @return planStatistics
     */
    public static PlanStatistics getMatchedPlanStatistics(RecentRunsPlanStatistics planStatistics,
            ConnectContext connectContext) {
        RecentRunsPlanStatisticsEntry entry = getMatchedEntry(planStatistics, connectContext);
        return entry == null ? null : entry.getPlanStatistics();
    }

    /**
     * The matched learned entry, i.e. its plan statistics together with the input table statistics
     * of the run it was measured in (the read side judges an entry by those, see
     * {@code HboStructFreshness.ofLearnedEntry}). Null when no entry matches.
     */
    public static RecentRunsPlanStatisticsEntry getMatchedEntry(RecentRunsPlanStatistics planStatistics,
            ConnectContext connectContext) {
        // an entry injected by HBO SET LEARNED STATISTICS carries no input table statistics; it is a
        // wildcard that matches by fingerprint alone. A published entry always carries the rows of at
        // least one scan (see InputTableStatisticsInfo#hasInputTables, the publish path drops entries
        // which recorded none), so an empty input list can only be a manual injection
        for (RecentRunsPlanStatisticsEntry injected : planStatistics.getRecentRunsStatistics()) {
            if (injected.getInputTableStatistics().isEmpty()) {
                return injected;
            }
        }
        RecentRunsPlanStatisticsEntry matchedEntry = null;
        // NOTE: get current inputTableStatistics is difficult, consider the case:
        // select ... from t where c1 = 1 followed by select ... from t where c1 = 1 and c2 = 2
        // since the input table t will have two entries in recentRunEntries list,
        // if the getPlanNodeInputTableStatistics only find the table entry by the table name,
        // it may find the wrong entry for the different filter pattern. By contract, use current planStatistics
        // is relative safe because the plan hash has ensured the plan pattern, such as partition number,
        // filter pattern are matched, although the constant in filter may not be same.
        // After considering the above situation, current solution is as following:
        // firstly find an initial entry, e.g, the latest entry, of currentInputTablesStatistics.
        // then adjust the initial info based on the filter info.
        if (!planStatistics.getRecentRunsStatistics().isEmpty()) {
            // use the latest entry as initial entry, which will be updated with the filter info.
            int initialIndex = planStatistics.getRecentRunsStatistics().size() - 1;
            List<PlanStatistics> initialInputTableStatistics = planStatistics.getRecentRunsStatistics()
                    .get(initialIndex).getInputTableStatistics();
            if (!initialInputTableStatistics.isEmpty()) {
                Optional<List<PlanStatistics>> inputTableStatistics = getFilterAdjustedInputTableStatistics(
                        initialInputTableStatistics, connectContext);
                if (inputTableStatistics.isPresent()) {
                    double rfsafeThreshold = -1.0;
                    //double rowCountMatchingThreshold = 0.1;
                    boolean isEnableHboNonStrictMatchingMode = false;
                    if (connectContext != null && connectContext.getSessionVariable() != null) {
                        rfsafeThreshold = connectContext.getSessionVariable().getHboRfSafeThreshold();
                        //rowCountMatchingThreshold = connectContext.getSessionVariable().getHboRowMatchingThreshold();
                        isEnableHboNonStrictMatchingMode = connectContext.getSessionVariable()
                                .isEnableHboNonStrictMatchingMode();
                    }
                    Optional<RecentRunsPlanStatisticsEntry> recentRunsPlanStatisticsEntry
                            = HboUtils.getMatchedHboPlanStatisticsEntry(
                                    planStatistics, inputTableStatistics.get(),
                                    rfsafeThreshold, isEnableHboNonStrictMatchingMode);
                    if (recentRunsPlanStatisticsEntry.isPresent()) {
                        matchedEntry = recentRunsPlanStatisticsEntry.get();
                    }
                }
            }
        }
        return matchedEntry;
    }

    /**
     * Judge whether this filter is on logical scan.
     * @param filter filter
     * @return whether this filter is on logical scan.
     */
    public static boolean isLogicalFilterOnLogicalScan(Filter filter) {
        return filter instanceof LogicalFilter
                && ((LogicalFilter<?>) filter).child() instanceof GroupPlan
                && ((GroupPlan) ((LogicalFilter<?>) filter).child()).getGroup() != null
                && !((GroupPlan) ((LogicalFilter<?>) filter).child()).getGroup().getLogicalExpressions().isEmpty()
                && ((GroupPlan) ((LogicalFilter<?>) filter).child()).getGroup().getLogicalExpressions().get(0)
                .getPlan() instanceof LogicalOlapScan;
    }

    /**
     * Judge whether this filter is on physical scan.
     * @param filter filter node
     * @return whether this filter is on physical scan.
     */
    public static boolean isPhysicalFilterOnPhysicalScan(Filter filter) {
        return filter instanceof PhysicalFilter
                && ((PhysicalFilter<?>) filter).child() instanceof GroupPlan
                && ((GroupPlan) ((PhysicalFilter<?>) filter).child()).getGroup() != null
                && !((GroupPlan) ((PhysicalFilter<?>) filter).child()).getGroup().getPhysicalExpressions().isEmpty()
                && ((GroupPlan) ((PhysicalFilter<?>) filter).child()).getGroup().getPhysicalExpressions().get(0)
                .getPlan() instanceof PhysicalOlapScan;
    }

    /**
     * Get scan node of under filter node, during stats. calculation stage.
     * @param filterNode filter node
     * @return scan node
     */
    public static AbstractPlan getScanUnderFilterNode(Filter filterNode) {
        AbstractPlan scanNodePlan;
        if (isLogicalFilterOnLogicalScan(filterNode)) {
            scanNodePlan = (LogicalOlapScan) ((GroupPlan) ((LogicalFilter<?>) filterNode).child())
                    .getGroup().getLogicalExpressions().get(0).getPlan();
        } else if (isPhysicalFilterOnPhysicalScan(filterNode)) {
            scanNodePlan = (PhysicalOlapScan) ((GroupPlan) ((PhysicalFilter<?>) filterNode).child())
                    .getGroup().getPhysicalExpressions().get(0).getPlan();
        } else {
            throw new AnalysisException("unexpected filter type");
        }
        return scanNodePlan;
    }

    private static PlanStatistics generateScanPlanStatistics(int nodeId,
            List<TPlanNodeRuntimeStatsItem> planNodeRuntimeStats,
            PhysicalOlapScan scan, Map<RelationId, Set<Expression>> scanToFilterMap) {
        for (TPlanNodeRuntimeStatsItem item : planNodeRuntimeStats) {
            if (item.node_id == nodeId) {
                return PlanStatistics.buildFromStatsItem(item, scan, scanToFilterMap);
            }
        }
        return PlanStatistics.EMPTY;
    }

    private static InputTableStatisticsInfo buildHboInputTableStatisticsInfo(PhysicalPlan root,
            Map<PhysicalPlan, Integer> planToIdMap, Map<RelationId, Set<Expression>> scanToFilterMap,
            List<TPlanNodeRuntimeStatsItem> statsItem) {
        ImmutableList.Builder<PlanStatistics> inputTableStatisticsBuilder = ImmutableList.builder();
        List<PhysicalOlapScan> scans = root.collectToList(PhysicalOlapScan.class::isInstance);
        if (!root.collectToList(PhysicalFileScan.class::isInstance).isEmpty()) {
            // neither the rows nor the predicate of an external scan are part of what this entry records,
            // so an entry published for a plan which reads one could be applied to a query which filters
            // that table differently: a plan with an input we cannot describe is not published at all
            return new InputTableStatisticsInfo(Optional.empty());
        }
        int recorded = 0;
        for (PhysicalOlapScan scan : scans) {
            Integer nodeId = planToIdMap.get(scan);
            if (nodeId != null) {
                PlanStatistics planStatistics = generateScanPlanStatistics(
                        nodeId, statsItem, scan, scanToFilterMap);
                if (!planStatistics.equals(PlanStatistics.EMPTY)) {
                    inputTableStatisticsBuilder.add(planStatistics);
                    recorded++;
                }
            }
        }
        if (recorded != scans.size()) {
            // the same argument for an internal scan which produced no statistics: an input the entry does
            // not describe also makes the matching of the entry unsound
            return new InputTableStatisticsInfo(Optional.empty());
        }
        return new InputTableStatisticsInfo(Optional.of(inputTableStatisticsBuilder.build()));
    }

    /**
     * Generate plan statistics map.
     * @param idToPlanMap idToPlanMap
     * @param planToIdMap planToIdMap
     * @param scanToFilterMap scanToFilterMap
     * @param curPlanNodeRuntimeStats curPlanNodeRuntimeStats
     * @param nodeFingerprints snapshot of nereids plan node id -> hbo fingerprint taken during
     *        planning (only populated when the struct-info fingerprint is enabled)
     * @return plan statistics map
     */
    public static Map<PlanNodeAndHash, PlanStatisticsWithInputInfo> genPlanStatisticsMap(
            Map<Integer, PhysicalPlan> idToPlanMap, Map<PhysicalPlan, Integer> planToIdMap,
            Map<RelationId, Set<Expression>> scanToFilterMap,
            List<TPlanNodeRuntimeStatsItem> curPlanNodeRuntimeStats,
            Map<Integer, String> nodeFingerprints) {
        Map<PlanNodeAndHash, PlanStatisticsWithInputInfo> outputPlanStatisticsMap = new HashMap<>();
        // the fingerprint a plan node was published under, so a second node with the same fingerprint
        // can be folded into it (the map above is keyed by the plan node identity as well)
        Map<String, PlanNodeAndHash> publishedKeyByHash = new HashMap<>();
        int missingFingerprints = 0;
        int skippedWithoutSnapshot = 0;
        for (TPlanNodeRuntimeStatsItem nodeStats : curPlanNodeRuntimeStats) {
            int nodeId = nodeStats.node_id;
            PhysicalPlan planNode = idToPlanMap.get(nodeId);
            if (planNode == null) {
                continue;
            }
            PlanStatistics curPlanStatistics = PlanStatistics.buildFromStatsItem(
                    nodeStats, planNode, scanToFilterMap);
            InputTableStatisticsInfo inputTableStatisticsInfo = buildHboInputTableStatisticsInfo(
                    planNode, planToIdMap, scanToFilterMap, curPlanNodeRuntimeStats);
            Optional<String> hash;
            if (nodeFingerprints != null && nodeFingerprints.containsKey(nodeId)) {
                String snapshot = nodeFingerprints.get(nodeId);
                if (GroupStructInfo.UNSUPPORTED_FINGERPRINT.equals(snapshot)) {
                    // the node is deliberately excluded from the hbo fingerprint (its group is
                    // unsupported), so its missing fingerprint is not a diagnostic gap
                    continue;
                }
                hash = Optional.ofNullable(snapshot);
            } else {
                // no planning-time snapshot for this node: skip it
                skippedWithoutSnapshot++;
                if (nodeFingerprints != null && !nodeFingerprints.isEmpty()) {
                    missingFingerprints++;
                }
                continue;
            }
            if (!hash.isPresent()) {
                continue;
            }
            PlanNodeAndHash planNodeAndHash = new PlanNodeAndHash((AbstractPlan) planNode, hash);
            PlanNodeAndHash publishedKey = publishedKeyByHash.get(hash.get());
            if (publishedKey == null) {
                publishedKeyByHash.put(hash.get(), planNodeAndHash);
                outputPlanStatisticsMap.put(planNodeAndHash, new PlanStatisticsWithInputInfo(
                        nodeId, curPlanStatistics, inputTableStatisticsInfo));
                continue;
            }
            // a second runtime node with the same fingerprint (the two scans of a self join, for
            // instance): the provider stores one entry per fingerprint, so the input statistics of both
            // nodes are folded here - writing both would let the last write discard the other node's
            // rows, and the drift comparison of the published entry expects the rows of every scan
            PlanStatisticsWithInputInfo published = outputPlanStatisticsMap.get(publishedKey);
            outputPlanStatisticsMap.put(publishedKey, new PlanStatisticsWithInputInfo(
                    published.getId(), published.getPlanStatistics(),
                    published.getInputTableInfo().merge(inputTableStatisticsInfo)));
        }
        if (missingFingerprints > 0) {
            LOG.warn("hbo struct fingerprint snapshot missing for {} of {} plan nodes",
                    missingFingerprints, curPlanNodeRuntimeStats.size());
        } else if (skippedWithoutSnapshot > 0) {
            // the whole per-query snapshot is empty (e.g. every group resolved INVALID): the
            // worst diagnostic case must not be silent, unlike a partially populated snapshot
            LOG.warn("hbo struct fingerprint snapshot is empty: skipped {} of {} plan nodes; "
                    + "hbo statistics for this query will not be published",
                    skippedWithoutSnapshot, curPlanNodeRuntimeStats.size());
        }
        return outputPlanStatisticsMap;
    }
}
