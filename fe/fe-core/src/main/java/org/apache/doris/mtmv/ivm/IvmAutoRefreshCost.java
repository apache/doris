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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.stream.BaseTableStream.StreamScanType;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.catalog.stream.StreamRowCountEstimator;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.MetaLockUtils;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVPartitionUtil;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mtmv.MTMVPlanUtil.QueryAnalysisResult;
import org.apache.doris.mtmv.MTMVRefreshContext;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.nereids.trees.plans.commands.info.RefreshMTMVInfo.RefreshMode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.math.LongMath;

import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/** Estimates the cost of covering the same IVM change window through two existing refresh paths. */
public final class IvmAutoRefreshCost {
    private IvmAutoRefreshCost() {
    }

    /** Bytes estimated from reported index sizes. Sink exchange is charged one copy of the write payload. */
    record Cost(long readBytes, long exchangeBytes, long writeBytes) {
        Cost plus(Cost other) {
            return new Cost(LongMath.saturatedAdd(readBytes, other.readBytes),
                    LongMath.saturatedAdd(exchangeBytes, other.exchangeBytes),
                    LongMath.saturatedAdd(writeBytes, other.writeBytes));
        }

        long totalBytes() {
            return LongMath.saturatedAdd(readBytes, LongMath.saturatedAdd(exchangeBytes, writeBytes));
        }

        String describe() {
            return "read=" + readBytes + ", exchange=" + exchangeBytes + ", write=" + writeBytes
                    + ", total=" + totalBytes() + " bytes";
        }
    }

    /** Costs are present only after eligibility, scope equivalence, and statistics checks succeed. */
    public record Assessment(Optional<Comparison> comparison, int partitionCount, String reason) {
        static Assessment unavailable(String reason) {
            return new Assessment(Optional.empty(), 0, reason);
        }

        public boolean prefersPartitions() {
            return comparison.map(cost -> cost.preferred() == RefreshMode.PARTITIONS).orElse(false);
        }

        String explain(boolean enabled) {
            String header = "IVM AUTO refresh\nCost-based selection enabled: " + enabled + "\n";
            return header + comparison.map(cost -> cost.describe(partitionCount, reason))
                    .orElse("Recommendation: DEFAULT\nReason: " + reason + "\n");
        }
    }

    record Comparison(Cost incremental, Cost rebuild) {
        RefreshMode preferred() {
            return rebuild.totalBytes() < incremental.totalBytes() ? RefreshMode.PARTITIONS : RefreshMode.INCREMENTAL;
        }

        String describe(int partitionCount, String reason) {
            return "Recommendation: " + preferred() + "\nReason: " + reason
                    + "\nAffected partitions: " + partitionCount
                    + "\nINCREMENTAL: " + incremental.describe()
                    + "\nPARTITIONS: " + rebuild.describe() + "\n";
        }
    }

    private record PlannedPartitions(MTMVRefreshContext context, Set<String> names) {
    }

    private record IndexSize(long rows, long bytes) {
        static Optional<IndexSize> from(MaterializedIndex index) {
            if (index == null || !index.getRowCountReported()) {
                return Optional.empty();
            }
            long rows = StreamRowCountEstimator.rowCount(index);
            long bytes = index.getDataSize(true, false);
            if (rows < 0 || bytes < 0 || (rows > 0 && bytes == 0)) {
                return Optional.empty();
            }
            return Optional.of(new IndexSize(rows, bytes));
        }

        long bytesForRows(long estimatedRows) {
            return scaleBytes(bytes, estimatedRows, rows);
        }
    }

    /** Inspects the current state without syncing partitions, starting a transaction, or consuming a stream. */
    public static String explain(MTMV mtmv, ConnectContext ctx) {
        boolean enabled = mtmv.isIvmCostBasedAutoRefreshEnabled();
        if (!mtmv.isIvm() || Config.isCloudMode()) {
            return Assessment.unavailable("Requires a shared-nothing IVM materialized view").explain(enabled);
        }
        QueryAnalysisResult analysis = MTMVPlanUtil.getBaseTableFromQuery(mtmv.getQuerySql(), ctx);
        return assess(mtmv, analysis, Optional.empty()).explain(enabled);
    }

    /** Receives the same partition plan the refresh task would execute. */
    public static Assessment assess(MTMVRefreshContext context, QueryAnalysisResult analysis,
            Collection<String> partitions) {
        return assess(context.getMtmv(), analysis,
                Optional.of(new PlannedPartitions(context, Set.copyOf(partitions))));
    }

    private static Assessment assess(MTMV mtmv, QueryAnalysisResult analysis, Optional<PlannedPartitions> planned) {
        if (!mtmv.isIvm() || Config.isCloudMode()) {
            return Assessment.unavailable("Requires a shared-nothing IVM materialized view");
        }
        if (!analysis.hasSingleOlapScan() || analysis.getAllLevelTables().size() != 1
                || analysis.getOneLevelTables().size() != 1
                || !(analysis.getAllLevelTables().iterator().next() instanceof OlapTable source)
                || source instanceof MTMV || !analysis.getOneLevelTables().contains(source)) {
            return Assessment.unavailable("Requires a single native OLAP scan");
        }

        List<TableIf> tables = List.<TableIf>of(source, mtmv).stream()
                .sorted(Comparator.comparingLong(TableIf::getId)).toList();
        MetaLockUtils.readLockTables(tables);
        try {
            if (mtmv.getMvPartitionInfo().getPartitionType() != MTMVPartitionType.FOLLOW_BASE_TABLE
                    || !mtmv.getExcludedTriggerTables().isEmpty() || !source.hasChangelog()) {
                return Assessment.unavailable("Requires direct base partition mapping and a changelog");
            }
            if (mtmv.getStatus().getState() != MTMVState.NORMAL || !mtmv.hasRefreshSnapshot()
                    || !mtmv.hasSucceededIvmRefresh() || !mtmv.getPartitionsNeedingRebuild().isEmpty()) {
                return Assessment.unavailable("The materialized view needs a refresh baseline");
            }
            PlannedPartitions plan;
            if (planned.isPresent()) {
                plan = planned.get();
            } else {
                MTMVRefreshContext context = MTMVRefreshContext.buildContext(mtmv, Map.of());
                Set<String> partitions = Set.copyOf(
                        MTMVPartitionUtil.getMTMVNeedRefreshPartitions(context, Set.of(new BaseTableInfo(source))));
                plan = new PlannedPartitions(context, partitions);
            }
            return compare(source, mtmv, plan, analysis.containsAggregate());
        } catch (AnalysisException | IvmException e) {
            return Assessment.unavailable("Could not assess refresh candidates: " + e.getMessage());
        } finally {
            MetaLockUtils.readUnlockTables(tables);
        }
    }

    private static Assessment compare(OlapTable source, MTMV mtmv, PlannedPartitions plan, boolean aggregate) {
        Map<String, Partition> mapping = oneToOneMapping(source, mtmv, plan.context().getPartitionMappings());
        if (mapping.isEmpty()) {
            return Assessment.unavailable("Base and view partitions do not have an exact one-to-one mapping");
        }
        OlapTableStream stream = IvmUtil.getIvmStream(mtmv, source);
        List<Long> ids = mapping.values().stream().map(Partition::getId).toList();
        Map<Long, PartitionStreamState> offsets = stream.snapshotPartitionStates(ids);
        Map<String, Long> versions = plan.context().getBaseVersions().getPartitionVersions(source);
        Set<String> changed = new HashSet<>();
        Cost incremental = new Cost(0, 0, 0);
        Cost rebuild = new Cost(0, 0, 0);
        long changelogIndexId = source.getChangelogIndexMeta().getIndexId();
        long cutoff = source.hasChangelogTtl() ? TSOTimestamp.calculateCutoff(
                TSOTimestamp.composePhysicalTimestamp(System.currentTimeMillis()),
                source.getChangelogConfig().getTtlSeconds()) : -1;
        boolean unique = source.getEnableUniqueKeyMergeOnWrite();
        StreamScanType scanType = unique ? stream.getStreamScanType() : StreamScanType.APPEND_ONLY;

        for (Map.Entry<String, Partition> entry : mapping.entrySet()) {
            String mvPartitionName = entry.getKey();
            Partition basePartition = entry.getValue();
            Partition mvPartition = mtmv.getPartition(mvPartitionName);
            if (!hasStableVersions(basePartition, mvPartition, versions.get(basePartition.getName()))) {
                return Assessment.unavailable("Partition versions are moving or a publish is pending");
            }
            PartitionStreamState state = offsets.get(basePartition.getId());
            Long end = basePartition.getTso();
            // A partition that has never held data cannot contribute changes beyond the baseline.
            if (!basePartition.hasData() && !plan.names().contains(mvPartitionName)) {
                continue;
            }
            if (state == null || state.getHistoricalTso() != null || state.getOffset() == null
                    || state.getOffset() < 0 || end == null || end < state.getOffset()) {
                return Assessment.unavailable("A partition has no usable consumed offset");
            }
            if (end.equals(state.getOffset())) {
                continue;
            }
            if (TSOTimestamp.toExclusiveBound(state.getOffset()) < cutoff) {
                return Assessment.unavailable("A required changelog range falls outside retention");
            }
            changed.add(mvPartitionName);
            Optional<Comparison> costs = estimatePartitionCosts(basePartition, mvPartition, changelogIndexId,
                    state, unique, scanType, aggregate);
            if (costs.isEmpty()) {
                return Assessment.unavailable("Reported row counts or index sizes are incomplete");
            }
            incremental = incremental.plus(costs.get().incremental());
            rebuild = rebuild.plus(costs.get().rebuild());
        }
        return compareScopes(plan.names(), changed, incremental, rebuild);
    }

    private static Map<String, Partition> oneToOneMapping(OlapTable base, MTMV mtmv,
            Map<String, Map<MTMVRelatedTableIf, Set<String>>> mappings) {
        if (!mappings.keySet().equals(mtmv.getPartitionNames())) {
            return Map.of();
        }
        Set<String> baseNames = new HashSet<>();
        Map<String, Partition> result = new TreeMap<>();
        for (Map.Entry<String, Map<MTMVRelatedTableIf, Set<String>>> entry : mappings.entrySet()) {
            Map<MTMVRelatedTableIf, Set<String>> bySource = entry.getValue();
            Set<String> names = bySource.getOrDefault(base, Set.of());
            if (bySource.size() != 1 || names.size() != 1) {
                return Map.of();
            }
            String sourcePartitionName = names.iterator().next();
            Partition partition = base.getPartition(sourcePartitionName);
            if (partition == null || !baseNames.add(sourcePartitionName)) {
                return Map.of();
            }
            result.put(entry.getKey(), partition);
        }
        return baseNames.equals(base.getPartitionNames()) ? result : Map.of();
    }

    private static boolean hasStableVersions(Partition base, Partition mv, Long plannedVersion) {
        return plannedVersion != null && plannedVersion == base.getVisibleVersion()
                && base.getCommittedVersion() == base.getVisibleVersion()
                && mv.getCommittedVersion() == mv.getVisibleVersion();
    }

    private static Optional<Comparison> estimatePartitionCosts(Partition base, Partition mv, long changelogIndexId,
            PartitionStreamState state, boolean unique, StreamScanType type, boolean aggregate) {
        Optional<IndexSize> sourceSize = IndexSize.from(base.getBaseIndex());
        Optional<IndexSize> changes = IndexSize.from(base.getIndex(changelogIndexId));
        Optional<IndexSize> viewSize = IndexSize.from(mv.getBaseIndex());
        if (sourceSize.isEmpty() || changes.isEmpty() || viewSize.isEmpty()) {
            return Optional.empty();
        }
        return estimateReportedSizes(sourceSize.get(), changes.get(), viewSize.get(), state,
                unique, type, aggregate);
    }

    private static Optional<Comparison> estimateReportedSizes(IndexSize base, IndexSize changes, IndexSize view,
            PartitionStreamState state, boolean unique, StreamScanType type, boolean aggregate) {
        long before = state.getChangelogRowCount();
        // A positive TSO interval with a zero or negative count difference can be a stale report,
        // compaction, or TTL cleanup. It is insufficient evidence for changing the refresh path.
        if (before < 0 || changes.rows() <= before || view.rows() == 0) {
            return Optional.empty();
        }
        long records = changes.rows() - before;
        long rows = StreamRowCountEstimator.outputRows(records, unique, type);
        long read = changes.bytesForRows(records);
        if (aggregate) {
            read = LongMath.saturatedAdd(read, view.bytes());
        }
        long incrementalWrite = view.bytesForRows(rows);
        long rebuildWrite = view.bytes();
        if (!aggregate && state.getBaseRowCount() > 0) {
            rebuildWrite = scaleBytes(view.bytes(), base.rows(), state.getBaseRowCount());
        }
        return Optional.of(new Comparison(new Cost(read, incrementalWrite, incrementalWrite),
                new Cost(base.bytes(), rebuildWrite, rebuildWrite)));
    }

    static Assessment compareScopes(Set<String> partitionPlan, Set<String> changed, Cost incremental, Cost rebuild) {
        if (!partitionPlan.equals(changed)) {
            return Assessment.unavailable("Partition refresh and Stream changes cover different partitions");
        }
        if (changed.isEmpty()) {
            return Assessment.unavailable("No pending Stream changes");
        }
        return new Assessment(Optional.of(new Comparison(incremental, rebuild)), changed.size(),
                "Both candidates cover the same affected partitions. Lower estimated bytes wins");
    }

    private static long scaleBytes(long bytes, long estimatedRows, long sourceRows) {
        return (long) Math.ceil((double) bytes / sourceRows * estimatedRows);
    }
}
