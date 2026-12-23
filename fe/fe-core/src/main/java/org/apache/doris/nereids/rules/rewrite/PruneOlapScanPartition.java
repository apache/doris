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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.common.Pair;
import org.apache.doris.common.cache.NereidsSortedPartitionsCacheManager;
import org.apache.doris.nereids.pattern.MatchingContext;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.expression.rules.PartitionPruner;
import org.apache.doris.nereids.rules.expression.rules.PartitionPruner.PartitionPruneResult;
import org.apache.doris.nereids.rules.expression.rules.PartitionPruner.PartitionTableType;
import org.apache.doris.nereids.rules.expression.rules.SortedPartitionRanges;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.plans.PartitionPrunablePredicate;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalRelation;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Used to prune partition of olap scan, should execute after SwapProjectAndFilter, MergeConsecutiveFilters,
 * MergeConsecutiveProjects and all predicate push down related rules.
 */
public class PruneOlapScanPartition implements RewriteRuleFactory {

    @Override
    public List<Rule> buildRules() {
        return ImmutableList.of(
                logicalOlapScan()
                    .when(scan -> !scan.isPartitionPruned()
                            && (!scan.getManuallySpecifiedTabletIds().isEmpty()
                            || !scan.getManuallySpecifiedPartitions().isEmpty())
                            && scan.getTable().isPartitionedTable()
                    )
                    .thenApply(ctx -> {
                        // Case1: sql without filter condition, e.g. SELECT * FROM tbl PARTITION(p1)
                        // or SELECT * FROM tbl TABLET(${tabletID})
                        LogicalOlapScan scan = ctx.root;
                        OlapTable table = scan.getTable();
                        return prunePartition(scan, table, null, ctx).first;
                    }).toRule(RuleType.OLAP_SCAN_PARTITION_PRUNE),
                logicalFilter(logicalOlapScan()
                    .when(scan -> !scan.isPartitionPruned() && scan.getTable().isPartitionedTable()))
                    .thenApply(ctx -> {
                        // Case2: sql with filter condition, e.g. SELECT * FROM tbl (${tabletID}) WHERE part_column='x'
                        LogicalFilter<LogicalOlapScan> filter = ctx.root;
                        LogicalOlapScan scan = filter.child();
                        OlapTable table = scan.getTable();
                        Pair<LogicalRelation, Optional<Expression>> prunedRes
                                = prunePartition(scan, table, filter, ctx);
                        LogicalRelation rewrittenLogicalRelation = prunedRes.first;
                        if (rewrittenLogicalRelation == null) {
                            return null;
                        }
                        if (rewrittenLogicalRelation instanceof LogicalEmptyRelation) {
                            return rewrittenLogicalRelation;
                        }
                        boolean skipPrunePredicate = ctx.connectContext.getSessionVariable().skipPrunePredicate
                                || ctx.statementContext.isDelete()
                                || ctx.statementContext.isShortCircuitQuery();
                        if (!skipPrunePredicate && prunedRes.second.isPresent()) {
                            // Defer the predicate removal to PlanPostProcessor so that materialized-view
                            // rewrite still sees the original predicates. Otherwise, partition predicates
                            // that are equivalent to the surviving partition list would be silently
                            // dropped, leading to wrong results when an MV definition predicate matches
                            // the remaining conjuncts.
                            LogicalOlapScan prunedScan = (LogicalOlapScan) rewrittenLogicalRelation;
                            Set<Expression> prunableConjuncts = ExpressionUtils.extractConjunctionToSet(
                                    prunedRes.second.get());
                            // A filter on non-partition columns produces a synthetic TRUE.
                            if (prunableConjuncts.size() == 1 && prunableConjuncts.contains(BooleanLiteral.TRUE)) {
                                return filter.withChildren(ImmutableList.of(prunedScan));
                            }
                            List<Slot> partitionSlots = getPartitionSlots(prunedScan, prunedScan.getTable());
                            if (partitionSlots != null) {
                                PartitionPrunablePredicate entry = new PartitionPrunablePredicate(
                                        new HashSet<>(prunedScan.getSelectedPartitionIds()),
                                        partitionSlots,
                                        prunableConjuncts);
                                rewrittenLogicalRelation = prunedScan.withPartitionPrunablePredicates(
                                        Optional.of(entry));
                            }
                        }
                        return filter.withChildren(ImmutableList.of(rewrittenLogicalRelation));
                    }).toRule(RuleType.OLAP_SCAN_PARTITION_PRUNE)
        );
    }

    private Pair<LogicalRelation, Optional<Expression>> prunePartition(LogicalOlapScan scan,
                                      OlapTable table,
                                      LogicalFilter filter,
                                      MatchingContext ctx) {
        PartitionPruneResult<Long> prunedPartitionsByFilters =
                prunePartitionByFilters(scan, table, filter, ctx);
        List<Long> prunedPartitions = prunePartitionByTabletIds(scan, table, prunedPartitionsByFilters.partitions);
        if (prunedPartitions == null) {
            return Pair.of(null, Optional.empty());
        }
        boolean hasPartitionPredicate = prunedPartitionsByFilters.hasPartitionPredicate
                || !scan.getManuallySpecifiedPartitions().isEmpty()
                || !scan.getManuallySpecifiedTabletIds().isEmpty();
        if (prunedPartitions.isEmpty()) {
            // Keep scan for short-circuit point queries even when no partition matches.
            // ShortCircuitQueryContext needs the scan to initialize and cache the point-query path.
            if (filter != null && ctx.statementContext.isShortCircuitQuery()) {
                return Pair.of(scan.withSelectedPartitionIds(prunedPartitions, hasPartitionPredicate),
                        Optional.empty());
            }
            return Pair.of(new LogicalEmptyRelation(
                ConnectContext.get().getStatementContext().getNextRelationId(),
                ctx.root.getOutput()), Optional.empty());
        }
        return Pair.of(scan.withSelectedPartitionIds(prunedPartitions,
                hasPartitionPredicate),
                prunedPartitionsByFilters.prunedPartitionPredicate);
    }

    private PartitionPruneResult<Long> prunePartitionByFilters(LogicalOlapScan scan,
                                               OlapTable table,
                                               LogicalFilter filter,
                                               MatchingContext ctx) {
        Set<String> partitionColumnNameSet = Utils.execWithReturnVal(table::getPartitionColumnNames);
        if (partitionColumnNameSet.isEmpty()) {
            return new PartitionPruneResult<>(null, Optional.empty(), false);
        }
        List<Slot> partitionSlots = getPartitionSlots(scan, table);
        if (partitionSlots == null) {
            return new PartitionPruneResult<>(null, Optional.empty(), false);
        }
        PartitionInfo partitionInfo = table.getPartitionInfo();
        NereidsSortedPartitionsCacheManager sortedPartitionsCacheManager = Env.getCurrentEnv()
                .getSortedPartitionsCacheManager();
        List<Long> manuallySpecifiedPartitions = scan.getManuallySpecifiedPartitions();
        Map<Long, PartitionItem> idToPartitions;
        Optional<SortedPartitionRanges<Long>> sortedPartitionRanges = Optional.empty();
        if (manuallySpecifiedPartitions.isEmpty()) {
            Optional<SortedPartitionRanges<?>> sortedPartitionRangesOpt
                    = sortedPartitionsCacheManager.get(table, scan);
            if (sortedPartitionRangesOpt.isPresent()) {
                sortedPartitionRanges = (Optional) sortedPartitionRangesOpt;
            }
            idToPartitions = partitionInfo.getIdToItem(false);
        } else {
            Map<Long, PartitionItem> allPartitions = partitionInfo.getAllPartitions();
            idToPartitions = allPartitions.keySet().stream()
                    .filter(manuallySpecifiedPartitions::contains)
                    .collect(Collectors.toMap(Function.identity(), allPartitions::get));
        }
        if (filter != null) {
            return PartitionPruner.pruneWithResult(
                    partitionSlots, filter.getPredicate(), idToPartitions, ctx.cascadesContext,
                    PartitionTableType.OLAP, sortedPartitionRanges);
        } else if (!manuallySpecifiedPartitions.isEmpty()) {
            return new PartitionPruneResult<>(Utils.fastToImmutableList(idToPartitions.keySet()),
                    Optional.empty(), true);
        } else {
            return new PartitionPruneResult<>(null, Optional.empty(), false);
        }
    }

    private List<Slot> getPartitionSlots(LogicalOlapScan scan, OlapTable table) {
        List<Slot> output = scan.getOutput();
        PartitionInfo partitionInfo = table.getPartitionInfo();
        List<Column> partitionColumns = partitionInfo.getPartitionColumns();
        List<Slot> partitionSlots = new ArrayList<>(partitionColumns.size());
        for (Column column : partitionColumns) {
            Slot partitionSlot = null;
            // loop search is faster than build a map
            for (Slot slot : output) {
                if (slot.getName().equalsIgnoreCase(column.getName())) {
                    partitionSlot = slot;
                    break;
                }
            }
            if (partitionSlot == null) {
                return null;
            }
            partitionSlots.add(partitionSlot);
        }
        return partitionSlots;
    }

    private List<Long> prunePartitionByTabletIds(LogicalOlapScan scan,
                                                 OlapTable table,
                                                 List<Long> prunedPartitionsByFilters) {
        if (scan.getManuallySpecifiedTabletIds().size() == 0
                || (prunedPartitionsByFilters != null && prunedPartitionsByFilters.isEmpty())) {
            // `prunedPartitionsByFilters is not null and is empty` means empty partitions after pruner
            return prunedPartitionsByFilters;
        }

        Set<Long> selectedPartitions = new LinkedHashSet<>();
        if (prunedPartitionsByFilters != null) {
            selectedPartitions.addAll(prunedPartitionsByFilters);
        }

        Set<Long> manuallySpecifiedTabletIds = ImmutableSet.copyOf(scan.getManuallySpecifiedTabletIds());
        List<Long> selectPartitionIds = new ArrayList<>();
        for (Partition partition : table.getPartitions()) {
            if (!selectedPartitions.isEmpty() && !selectedPartitions.contains(partition.getId())) {
                continue;
            }
            MaterializedIndex baseIndex = table.getPartitionIndex(partition, table.getBaseIndexId());
            for (Tablet tablet : baseIndex.getTablets()) {
                if (manuallySpecifiedTabletIds.contains(tablet.getId())) {
                    selectPartitionIds.add(partition.getId());
                    break;
                }
            }
        }
        return selectPartitionIds;
    }
}
