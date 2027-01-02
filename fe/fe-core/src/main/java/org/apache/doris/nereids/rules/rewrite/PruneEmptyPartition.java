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

import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.transaction.TransactionEntry;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Used to prune empty partition.
 */
public class PruneEmptyPartition extends OneRewriteRuleFactory {
    public static final Logger LOG = LogManager.getLogger(PruneEmptyPartition.class);

    @Override
    public Rule build() {
        return logicalOlapScan().thenApply(ctx -> {
            // We still want to keep LogicalOlapScan even if partitions are empty,
            // so that the planner can build a scan node and the PreparedStatement can cache ShortCircuitQueryContext.
            if (ctx.connectContext != null && ctx.connectContext.getStatementContext() != null
                    && ctx.connectContext.getStatementContext().isShortCircuitQuery()) {
                return null;
            }
            LogicalOlapScan scan = ctx.root;
            OlapTable table = scan.getTable();
            List<Long> partitionIdsToPrune = scan.getSelectedPartitionIds();
            List<Long> ids = selectNonEmptyPartitionIds(table, scan, partitionIdsToPrune, ctx.statementContext);
            if (ctx.connectContext != null && ctx.connectContext.isTxnModel()) {
                // In transaction load, need to add empty partitions which have invisible data of sub transactions
                selectNonEmptyPartitionIdsForTxnLoad(ctx.connectContext.getTxnEntry(), table, scan.getSelectedIndexId(),
                        partitionIdsToPrune, ids);
            }
            if (partitionIdsToPrune.size() != ids.size()) {
                ctx.statementContext.getSqlCacheContext().ifPresent(cache -> {
                    Set<Long> emptyPartitions = new HashSet<>(partitionIdsToPrune);
                    emptyPartitions.removeAll(ids);
                    cache.addPrunedOlapPartitions(table, emptyPartitions);
                });
            }
            if (ids.isEmpty()) {
                return new LogicalEmptyRelation(ConnectContext.get().getStatementContext().getNextRelationId(),
                        scan.getOutput());
            }
            if (partitionIdsToPrune.equals(ids)) {
                // Not Prune actually, return directly
                return null;
            }
            return scan.withSelectedPartitionIds(ids);
        }).toRule(RuleType.PRUNE_EMPTY_PARTITION);
    }

    private static List<Long> selectNonEmptyPartitionIds(OlapTable table, LogicalOlapScan scan,
            List<Long> partitionIdsToPrune, StatementContext statementContext) {
        if (Config.isNotCloudMode()
                || table instanceof OlapTableStreamWrapper
                || (table instanceof OlapTableWrapper && ((OlapTableWrapper) table).hasFixedVisibleVersions())) {
            return table.selectNonEmptyPartitionIds(partitionIdsToPrune, scan.getStreamReadMode());
        }
        // Time-travel and non-fixed incremental/changelog scans must refresh from Meta Service
        // even when a Table Stream in the same statement pinned an earlier partition version.
        boolean forceRefreshFromMs =
                (scan.getScanParams().isPresent() && scan.getScanParams().get().incrementalRead())
                        || table instanceof OlapChangelogTableWrapper
                        || (statementContext != null
                                && statementContext.shouldBypassCloudVersionCache(table.getId()));
        if (forceRefreshFromMs) {
            return selectNonEmptyPartitionIdsFromMs(table, partitionIdsToPrune);
        }
        Map<Long, Pair<Long, Long>> pinnedCloudVersions = statementContext == null
                ? null : statementContext.getCloudPartitionVersionSnapshots();
        if (pinnedCloudVersions == null || pinnedCloudVersions.isEmpty()) {
            return table.selectNonEmptyPartitionIds(partitionIdsToPrune, scan.getStreamReadMode());
        }
        List<Long> unpinned = new ArrayList<>();
        for (Long partitionId : partitionIdsToPrune) {
            if (!pinnedCloudVersions.containsKey(partitionId)) {
                unpinned.add(partitionId);
            }
        }
        if (unpinned.size() == partitionIdsToPrune.size()) {
            return table.selectNonEmptyPartitionIds(partitionIdsToPrune, scan.getStreamReadMode());
        }
        Set<Long> unpinnedNonEmpty = unpinned.isEmpty()
                ? new HashSet<>()
                : new HashSet<>(table.selectNonEmptyPartitionIds(unpinned, scan.getStreamReadMode()));
        List<Long> result = new ArrayList<>(partitionIdsToPrune.size());
        for (Long partitionId : partitionIdsToPrune) {
            Pair<Long, Long> pinned = pinnedCloudVersions.get(partitionId);
            if (pinned != null) {
                if (pinned.first > Partition.PARTITION_INIT_VERSION) {
                    result.add(partitionId);
                }
            } else if (unpinnedNonEmpty.contains(partitionId)) {
                result.add(partitionId);
            }
        }
        return result;
    }

    private static List<Long> selectNonEmptyPartitionIdsFromMs(OlapTable table, List<Long> partitionIds) {
        List<CloudPartition> partitions = partitionIds.stream()
                .map(table::getPartition)
                .filter(Objects::nonNull)
                .map(partition -> (CloudPartition) partition)
                .collect(Collectors.toList());
        return CloudPartition.selectNonEmptyPartitionIdsFromMs(partitions);
    }

    private void selectNonEmptyPartitionIdsForTxnLoad(TransactionEntry txnEntry, OlapTable table, long indexId,
            List<Long> selectedPartitions, List<Long> nonEmptyPartitionIds) {
        for (Long selectedPartitionId : selectedPartitions) {
            if (nonEmptyPartitionIds.contains(selectedPartitionId)) {
                continue;
            }
            Partition partition = table.getPartition(selectedPartitionId);
            if (partition == null) {
                continue;
            }
            if (!txnEntry.getPartitionSubTxnIds(table.getId(), partition, indexId).isEmpty()) {
                nonEmptyPartitionIds.add(selectedPartitionId);
            }
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("add partition for txn load, table: {}, selected partitions: {}, non empty partitions: {}",
                    table.getId(), selectedPartitions, nonEmptyPartitionIds);
        }
    }
}
