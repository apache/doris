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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVPropertyUtil;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.rules.analysis.CloudTableStreamReadStateHook;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.types.DataType;

import com.google.common.base.Preconditions;
import com.google.common.math.LongMath;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Mutable state owned by one recursive delta rewrite.
 *
 * <p>It deliberately is not the visitor context: visitor callbacks still receive the immutable
 * {@link IvmIncrRefreshContext}. The state only carries scan-local rewrite data and the deterministic
 * left-to-right delta scan index.
 */
class IvmDeltaRewriteState {
    private final Map<OlapTable, OlapTableStream> streams;
    private final boolean includeExhaustedStreams;
    private final boolean keepJoinOrder;
    /** Null for an append-only detail MV, whose delta allocates no sequence. */
    private final IvmSequenceCalculator sequenceCalculator;
    /**
     * Window partition ids (last N partitions by partition value) per base table,
     * configured via the {@code ivm_partition_window_limit} MTMV property. A {@code null}
     * value means the table is unlimited (full table).
     */
    private final Map<OlapTable, List<Long>> windowPartitionIdsByTable;
    /** True if any base table appears in more than one scan (self-join). */
    private final boolean hasDuplicateBaseTable;
    /**
     * True if the MV's effective partition output slot in the query plan traces directly
     * to a recorded PCT base table partition column in {@code mtmv.getMvPartitionInfo()}.
     */
    private final boolean hasVerifiedMvPartitionKey;
    /** Normalized query root above any aggregate; used to trace MV visible keys to group keys. */
    private final Plan normalizedRootPlan;
    /** CTE producers registered during rewrite, ordered inner-first for root anchoring. */
    private final List<LogicalCTEProducer<Plan>> cteProducers = new ArrayList<>();
    private final Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>>
            cloudReadStates;
    private int nextDeltaScanIndex;

    /**
     * The state of a delta rewrite whose delta allocates sequence numbers, which is what a unique-key MV
     * needs: its sequence column orders the rows a delta writes against the rows the MV holds.
     */
    static IvmDeltaRewriteState forUniqueKeys(Plan plan, IvmIncrRefreshContext ctx, long sequencePrefix,
            Map<BaseTableInfo, Set<Long>> scopePartitionIds) {
        DataType sequenceType = DataType.fromCatalogType(ctx.getMtmv().getColumn(Column.SEQUENCE_COL).getType());
        return create(plan, ctx, IvmSequenceCalculator.create(sequencePrefix, sequenceType), scopePartitionIds);
    }

    /**
     * The state of a delta rewrite that allocates no sequence and carries no sign: an append-only detail
     * MV has no sequence column, and every row its delta produces is an append, so there is nothing for a
     * sequence to order. Nothing here reads the MV's schema, which is what keeps the sequence column the
     * unique-key model carries out of this path entirely.
     */
    static IvmDeltaRewriteState forAppendOnlyDup(Plan plan, IvmIncrRefreshContext ctx,
            Map<BaseTableInfo, Set<Long>> scopePartitionIds) {
        return create(plan, ctx, null, scopePartitionIds);
    }

    private static IvmDeltaRewriteState create(Plan plan, IvmIncrRefreshContext ctx,
            IvmSequenceCalculator sequenceCalculator, Map<BaseTableInfo, Set<Long>> scopePartitionIds) {
        Map<OlapTable, OlapTableStream> streams = new HashMap<>();
        // Window limits apply to every base table in the plan, including excluded
        // trigger tables (their snapshot side is windowed too, so the property saves
        // the join-opposite scan cost even when the table produces no delta).
        Set<OlapTable> planTables = new HashSet<>();
        boolean[] hasDuplicateBaseTable = {false};
        Set<TableNameInfo> excludedTriggerTables = ctx.getMtmv().getExcludedTriggerTables();
        plan.foreach(node -> {
            if (!(node instanceof LogicalOlapScan)) {
                return;
            }
            LogicalOlapScan scan = (LogicalOlapScan) node;
            OlapTable table = (OlapTable) scan.getTable();
            if (!planTables.add(table)) {
                hasDuplicateBaseTable[0] = true;
            }
            if (IvmUtil.isExcludedTriggerTable(excludedTriggerTables, scan)) {
                return;
            }
            streams.put(table, IvmUtil.getIvmStream(ctx.getMtmv(), table));
        });
        Map<TableNameInfo, Integer> windowLimits =
                MTMVPropertyUtil.getIvmPartitionWindowLimit(ctx.getMtmv().getMvProperties());
        Map<OlapTable, List<Long>> windowPartitionIdsByTable = new HashMap<>();
        if (!windowLimits.isEmpty()) {
            for (OlapTable table : planTables) {
                windowPartitionIdsByTable.put(table, MTMVPropertyUtil.getIvmPartitionWindowIds(table,
                        new TableNameInfo(table.getFullQualifiers()), windowLimits));
            }
        }
        applyScopePartitionIds(windowPartitionIdsByTable, planTables, scopePartitionIds);
        boolean hasVerifiedMvPartitionKey = IvmAggDeltaHandler.hasVerifiedMvPartitionKey(plan, ctx.getMtmv());
        Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> cloudReadStates =
                resolveCloudReadStates(plan, streams, windowPartitionIdsByTable, ctx);
        return new IvmDeltaRewriteState(streams, ctx.isIncludeExhaustedStreams(),
                ctx.getConnectContext().getStatementContext().hasSuccessfulJoinOrderHint(), sequenceCalculator,
                windowPartitionIdsByTable, hasDuplicateBaseTable[0], hasVerifiedMvPartitionKey, plan, cloudReadStates);
    }

    private static Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>>
            resolveCloudReadStates(Plan plan, Map<OlapTable, OlapTableStream> streams,
                    Map<OlapTable, List<Long>> windowPartitionIdsByTable, IvmIncrRefreshContext ctx) {
        if (Config.isNotCloudMode() || streams.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<Cloud.TableStreamIdentityPB, Set<Long>> requestedPartitions = new LinkedHashMap<>();
        Map<Cloud.TableStreamIdentityPB, OlapTable> baseTablesByIdentity = new LinkedHashMap<>();
        plan.foreach(node -> {
            if (!(node instanceof LogicalOlapScan) || node instanceof LogicalOlapTableStreamScan) {
                return;
            }
            LogicalOlapScan scan = (LogicalOlapScan) node;
            OlapTable table = (OlapTable) scan.getTable();
            OlapTableStream stream = streams.get(table);
            if (stream == null) {
                return;
            }
            List<Long> windowIds = windowPartitionIdsByTable.get(table);
            List<Long> partitionIds = scan.getSelectedPartitionIds();
            if (windowIds != null) {
                if (partitionIds.isEmpty()) {
                    partitionIds = windowIds;
                } else {
                    Set<Long> windowIdSet = new HashSet<>(windowIds);
                    partitionIds = partitionIds.stream()
                            .filter(windowIdSet::contains)
                            .collect(Collectors.toList());
                }
            } else if (partitionIds.isEmpty()) {
                partitionIds = table.getPartitionIds();
            }
            if (partitionIds.isEmpty()) {
                return;
            }
            Cloud.TableStreamIdentityPB identity = stream.getCloudIdentity();
            requestedPartitions.computeIfAbsent(identity, ignored -> new LinkedHashSet<>()).addAll(partitionIds);
            baseTablesByIdentity.putIfAbsent(identity, table);
        });
        if (requestedPartitions.isEmpty()) {
            return Collections.emptyMap();
        }
        return CloudTableStreamReadStateHook.resolveReadStates(
                requestedPartitions, baseTablesByIdentity, ctx.getConnectContext().getStatementContext());
    }

    private IvmDeltaRewriteState(Map<OlapTable, OlapTableStream> streams,
            boolean includeExhaustedStreams, boolean keepJoinOrder, IvmSequenceCalculator sequenceCalculator,
            Map<OlapTable, List<Long>> windowPartitionIdsByTable, boolean hasDuplicateBaseTable,
            boolean hasVerifiedMvPartitionKey, Plan normalizedRootPlan,
            Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> cloudReadStates) {
        this.streams = new HashMap<>(streams);
        this.includeExhaustedStreams = includeExhaustedStreams;
        this.keepJoinOrder = keepJoinOrder;
        this.sequenceCalculator = sequenceCalculator;
        this.windowPartitionIdsByTable = windowPartitionIdsByTable;
        this.hasDuplicateBaseTable = hasDuplicateBaseTable;
        this.hasVerifiedMvPartitionKey = hasVerifiedMvPartitionKey;
        this.normalizedRootPlan = normalizedRootPlan;
        this.cloudReadStates = cloudReadStates;
    }

    /**
     * The unique-key state over streams, windows and sequence encoding that have already been collected.
     */
    IvmDeltaRewriteState(Map<OlapTable, OlapTableStream> streams, boolean includeExhaustedStreams,
            long sequencePrefix, DataType sequenceType, Map<OlapTable, List<Long>> windowPartitionIdsByTable) {
        this(streams, includeExhaustedStreams, false, IvmSequenceCalculator.create(sequencePrefix, sequenceType),
                windowPartitionIdsByTable, false, false, null, Collections.emptyMap());
    }

    boolean hasDuplicateBaseTable() {
        return hasDuplicateBaseTable;
    }

    boolean hasVerifiedMvPartitionKey() {
        return hasVerifiedMvPartitionKey;
    }

    Plan normalizedRootPlan() {
        return normalizedRootPlan;
    }

    boolean keepJoinOrder() {
        return keepJoinOrder;
    }

    /**
     * Limits every base table whose partition column feeds the MV's partition column to the base
     * partitions the MV's partition definition keeps. The delta and the join-opposite snapshot
     * would otherwise also read base partitions the MV does not keep, expired by
     * partition_sync_limit, and then try to write their rows into MV partitions that do not exist,
     * which fails the whole insert with "no partition for this tuple" and takes the partitions
     * that do exist down with it.
     *
     * <p>The limit is the partition set the MV is aligned to rather than the partitions it already
     * has, so a base partition whose MV partition has not been added yet stays readable: the
     * refresh still reports the missing partition and recovers it by syncing.
     *
     * <p>Tables outside {@code scopePartitionIds} keep their full read: the MV partition column
     * does not come from them, so limiting them would change join results without narrowing the
     * set of MV partitions the delta can target. A scope that covers every partition of its table
     * is left alone as well, so an MV that mirrors all of its base partitions keeps the plan it
     * had before this restriction existed. An entry with no partitions is the opposite case and is
     * applied as it stands: the scan then reads nothing, which is how the delta and the snapshot
     * side both stay out of a table the MV has no partition for.
     *
     * <p>The scope is keyed by base table identity, but only olap tables are reachable here: the
     * delta reads them through {@code OlapTableStream} and restricts a scan by partition id.
     */
    private static void applyScopePartitionIds(Map<OlapTable, List<Long>> windowPartitionIdsByTable,
            Set<OlapTable> planTables, Map<BaseTableInfo, Set<Long>> scopePartitionIds) {
        if (scopePartitionIds.isEmpty()) {
            return;
        }
        for (OlapTable table : planTables) {
            Set<Long> tableScope = scopePartitionIds.get(new BaseTableInfo(table));
            if (tableScope == null || tableScope.containsAll(table.getPartitionIds())) {
                continue;
            }
            List<Long> windowPartitionIds = windowPartitionIdsByTable.get(table);
            List<Long> readablePartitionIds;
            if (windowPartitionIds == null) {
                readablePartitionIds = new ArrayList<>(tableScope);
            } else {
                // Both limits apply, so only their intersection is readable. One keeps the
                // partitions above a time cutoff and the other the last N by partition value, so
                // each is a suffix of the same value order and the two cannot be disjoint.
                readablePartitionIds = new ArrayList<>();
                for (Long partitionId : windowPartitionIds) {
                    if (tableScope.contains(partitionId)) {
                        readablePartitionIds.add(partitionId);
                    }
                }
            }
            // Sorted like every other partition selection handed to a scan, so the plan shape does
            // not depend on the order the two limits were combined in.
            readablePartitionIds.sort(Long::compareTo);
            windowPartitionIdsByTable.put(table, readablePartitionIds);
        }
    }

    /**
     * Restricts a scan's selected partitions to the configured window. Returns the same scan
     * when the table is unlimited or the selection already fits the window.
     */
    LogicalOlapScan restrictWindow(LogicalOlapScan scan) {
        List<Long> windowPartitionIds = windowPartitionIdsByTable.get(scan.getTable());
        if (windowPartitionIds == null) {
            return scan;
        }
        List<Long> restricted = windowPartitionIds(scan, windowPartitionIds);
        if (restricted.equals(scan.getSelectedPartitionIds())) {
            return scan;
        }
        return scan.withSelectedPartitionIds(restricted);
    }

    private List<Long> windowPartitionIds(LogicalOlapScan scan, List<Long> windowPartitionIds) {
        List<Long> selectedPartitionIds = scan.getSelectedPartitionIds();
        if (selectedPartitionIds.isEmpty()) {
            // Empty selection means all partitions; the window is the restriction.
            return windowPartitionIds;
        }
        Set<Long> windowPartitionIdSet = new HashSet<>(windowPartitionIds);
        return selectedPartitionIds.stream()
                .filter(windowPartitionIdSet::contains)
                .collect(Collectors.toList());
    }

    Optional<LogicalOlapTableStreamScan> createDeltaScan(LogicalOlapScan scan) {
        if (isExcluded(scan)) {
            return Optional.empty();
        }
        OlapTable originTable = (OlapTable) scan.getTable();
        OlapTableStream stream = streams.get(originTable);
        if (stream == null) {
            throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                    "IVM: missing delta scan context for " + scan.getTable().getName());
        }
        List<Long> partitionIds = restrictWindow(scan).getSelectedPartitionIds();
        if (!includeExhaustedStreams && !hasPendingData(stream, partitionIds)) {
            return Optional.empty();
        }
        List<Long> tabletIds = scan.getSelectedTabletIds();
        if (!tabletIds.isEmpty() && !partitionIds.equals(scan.getSelectedPartitionIds())) {
            // The partition selection was narrowed by the window; narrow the tablet
            // selection to the window partitions' tablets as well.
            Set<Long> windowTabletIds = new HashSet<>();
            for (Long partitionId : partitionIds) {
                Partition partition = originTable.getPartition(partitionId);
                if (partition != null && partition.getIndex(originTable.getBaseIndexId()) != null) {
                    windowTabletIds.addAll(partition.getIndex(originTable.getBaseIndexId()).getTabletIdsInOrder());
                }
            }
            tabletIds = tabletIds.stream()
                    .filter(windowTabletIds::contains)
                    .collect(Collectors.toList());
        }
        OlapTableStreamWrapper streamWrapper = new OlapTableStreamWrapper(
                stream, originTable, partitionIds);
        return Optional.of(new LogicalOlapTableStreamScan(
                StatementScopeIdGenerator.newRelationId(),
                streamWrapper,
                scan.getQualifier(),
                partitionIds,
                tabletIds,
                scan.getHints(),
                scan.getTableSample(),
                scan.getOperativeSlots()));
    }

    boolean isExcluded(LogicalOlapScan scan) {
        return !streams.containsKey(scan.getTable());
    }

    OlapTableStream getStream(LogicalOlapScan scan) {
        OlapTableStream stream = streams.get(scan.getTable());
        if (stream == null) {
            throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                    "IVM: missing delta scan context for " + scan.getTable().getName());
        }
        return stream;
    }

    int nextDeltaIndex() {
        sequenceEncoding();
        int index = nextDeltaScanIndex++;
        if (index >= 1024) {
            throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                    "IVM: too many delta scans for sequence encoding: " + index);
        }
        return index;
    }

    Literal toSequence(int deltaIndex) {
        return sequenceEncoding().encode(deltaIndex, BigInteger.ZERO, true);
    }

    Expression toSequenceByDmlFactor(Expression dmlFactor, int deltaIndex) {
        return sequenceEncoding().encodeByDmlFactor(dmlFactor, deltaIndex);
    }

    /**
     * The sequence encoding of this delta rewrite. Only a unique-key MV's delta has one: an append-only
     * detail MV's rows carry no sign, and nothing about them needs ordering.
     */
    private IvmSequenceCalculator sequenceEncoding() {
        Preconditions.checkState(sequenceCalculator != null,
                "an append-only detail MV's delta allocates no sequence");
        return sequenceCalculator;
    }

    private boolean hasPendingData(OlapTableStream stream, List<Long> partitionIds) {
        OlapTable baseTable = stream.getBaseTableNullable();
        if (baseTable == null) {
            throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                    "IVM: stream base table is null for stream " + stream.getName());
        }
        Map<Long, Cloud.TableStreamPartitionReadStatePB> streamStates =
                Config.isCloudMode() ? cloudReadStates.get(stream.getCloudIdentity()) : null;
        for (Long partitionId : partitionIds) {
            Partition partition = baseTable.getPartition(partitionId);
            if (partition == null) {
                continue;
            }
            if (hasPartitionPendingData(stream, partition, streamStates)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns true when a SNAPSHOT stream scan actually has consumed partitions with pending delta
     * that require historical changelog reconstruction. DUP_KEYS snapshots and unconsumed or
     * caught-up partitions lower to a plain single-table OlapScan and should stay inline.
     */
    boolean requiresSnapshotRebuild(LogicalOlapTableStreamScan scan) {
        if (!scan.isSnapshot()) {
            return false;
        }
        OlapTable baseTable = scan.getTable().getBaseTable();
        if (baseTable == null || baseTable.getKeysType() == KeysType.DUP_KEYS) {
            return false;
        }
        OlapTableStream stream = streams.get(baseTable);
        if (stream == null) {
            return false;
        }
        List<Long> partitionIds = scan.getSelectedPartitionIds();
        if (partitionIds.isEmpty()) {
            partitionIds = new ArrayList<>(baseTable.getPartitionIds());
        }
        Map<Long, Cloud.TableStreamPartitionReadStatePB> streamStates =
                cloudReadStates.get(stream.getCloudIdentity());
        for (Long partitionId : partitionIds) {
            Partition partition = baseTable.getPartition(partitionId);
            if (partition != null && hasPartitionConsumedData(stream, partitionId, streamStates)
                    && (includeExhaustedStreams || hasPartitionPendingData(stream, partition, streamStates))) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasPartitionPendingData(OlapTableStream stream, Partition partition,
            Map<Long, Cloud.TableStreamPartitionReadStatePB> streamStates) {
        if (streamStates != null) {
            Cloud.TableStreamPartitionReadStatePB state = streamStates.get(partition.getId());
            if (state != null) {
                return state.getVisibleVersion() > Partition.PARTITION_INIT_VERSION
                        && (state.getOffsetState()
                                == Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING
                        || !state.hasOffsetTso()
                        || state.getOffsetTso() < state.getEndTso());
            }
        }
        return stream.hasData(partition);
    }

    private static boolean hasPartitionConsumedData(OlapTableStream stream, long partitionId,
            Map<Long, Cloud.TableStreamPartitionReadStatePB> streamStates) {
        if (streamStates != null) {
            Cloud.TableStreamPartitionReadStatePB state = streamStates.get(partitionId);
            if (state != null) {
                return state.getOffsetState() == Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED
                        && state.hasOffsetTso() && state.getOffsetTso() > 0;
            }
        }
        return stream.hasConsumedData(partitionId);
    }

    boolean preferPostSnapshotOnRight(Plan left, Plan right) {
        long leftRows = estimatePreSnapshotRebuildRows(left);
        // If left has no pending rebuildable rows (e.g. right-only delta/append), there is no
        // right pre-snapshot to avoid; keep L_post JOIN deltaR so L stays a plain OlapScan.
        if (leftRows <= 0L) {
            return false;
        }
        return estimatePreSnapshotRebuildRows(right) > leftRows;
    }

    /**
     * Estimates the number of base-table rows that would require pre-snapshot reconstruction if
     * {@code plan} is read as a pre-refresh snapshot. Only non-excluded tables with pending delta
     * partitions contribute to rebuild cost.
     */
    long estimatePreSnapshotRebuildRows(Plan plan) {
        long[] totalRows = {0L};
        plan.foreach(node -> {
            if (!(node instanceof LogicalOlapScan) || node instanceof LogicalOlapTableStreamScan) {
                return;
            }
            LogicalOlapScan scan = (LogicalOlapScan) node;
            if (isExcluded(scan)) {
                return;
            }
            OlapTable table = (OlapTable) scan.getTable();
            OlapTableStream stream = streams.get(table);
            if (stream == null) {
                return;
            }
            boolean hasWindowLimit = windowPartitionIdsByTable.get(table) != null;
            List<Long> partitionIds = restrictWindow(scan).getSelectedPartitionIds();
            if (partitionIds.isEmpty()) {
                if (hasWindowLimit || !scan.getSelectedPartitionIds().isEmpty()) {
                    // Window or explicit partition pruning produced an empty selection.
                    return;
                }
                partitionIds = new ArrayList<>(table.getPartitionIds());
            }
            long tableRebuildRows = 0L;
            boolean hasPendingPartition = false;
            Map<Long, Cloud.TableStreamPartitionReadStatePB> streamStates =
                    Config.isCloudMode() ? cloudReadStates.get(stream.getCloudIdentity()) : null;
            for (Long partitionId : partitionIds) {
                Partition partition = table.getPartition(partitionId);
                if (partition == null) {
                    continue;
                }
                // NormalizeOlapTableStreamScan.makeSnapshotScan skips partitions with no consumed
                // baseline (filterConsumedPartitionIds), so they incur zero pre-snapshot read cost.
                if (!hasPartitionConsumedData(stream, partitionId, streamStates)) {
                    continue;
                }
                if (!includeExhaustedStreams && !hasPartitionPendingData(stream, partition, streamStates)) {
                    continue;
                }
                hasPendingPartition = true;
                MaterializedIndex baseIndex = partition.getIndex(table.getBaseIndexId());
                if (baseIndex != null) {
                    long partRows = baseIndex.getRowCount();
                    if (partRows > 0) {
                        tableRebuildRows = LongMath.saturatedAdd(tableRebuildRows, partRows);
                    }
                }
            }
            if (hasPendingPartition && tableRebuildRows == 0L && !hasWindowLimit) {
                long fallbackRows = table.getRowCount();
                if (fallbackRows > 0) {
                    tableRebuildRows = fallbackRows;
                }
            }
            totalRows[0] = LongMath.saturatedAdd(totalRows[0], tableRebuildRows);
        });
        return totalRows[0];
    }

    /**
     * Registers a CTE producer to be anchored at the rewrite root once recursive rewriting completes.
     * Keeping producers out of intermediate subtrees lets {@code LogicalPlanDeepCopier} copy
     * consumers cleanly across nested joins.
     */
    LogicalCTEProducer<Plan> registerCteProducer(Plan childPlan, StatementContext statementContext) {
        CTEId cteId = statementContext != null
                ? statementContext.getNextCTEId()
                : StatementScopeIdGenerator.newCTEId();
        LogicalCTEProducer<Plan> producer = new LogicalCTEProducer<>(cteId, childPlan);
        if (statementContext != null) {
            statementContext.setCteProducer(cteId, producer);
            statementContext.addIvmGeneratedCteId(cteId);
        }
        cteProducers.add(producer);
        return producer;
    }

    /**
     * Creates a {@link LogicalCTEConsumer} for {@code producer} and remaps {@code sourceToProducerOutput}
     * onto the consumer's fresh output slots.
     */
    Pair<Plan, Map<Slot, Slot>> newCteConsumer(LogicalCTEProducer<Plan> producer,
            Map<Slot, Slot> sourceToProducerOutput, String cteName, StatementContext statementContext) {
        RelationId relationId = statementContext != null
                ? statementContext.getNextRelationId()
                : StatementScopeIdGenerator.newRelationId();
        LogicalCTEConsumer consumer = new LogicalCTEConsumer(relationId, producer.getCteId(), cteName, producer);
        Map<Slot, Slot> producerToConsumer = new HashMap<>();
        for (Map.Entry<Slot, Slot> entry : consumer.getConsumerToProducerOutputMap().entrySet()) {
            producerToConsumer.put(entry.getValue(), entry.getKey());
        }
        Map<Slot, Slot> sourceToConsumer = new HashMap<>();
        for (Map.Entry<Slot, Slot> entry : sourceToProducerOutput.entrySet()) {
            Slot consumerSlot = producerToConsumer.get(entry.getValue());
            if (consumerSlot != null) {
                sourceToConsumer.put(entry.getKey(), consumerSlot);
            }
        }
        return Pair.of(consumer, sourceToConsumer);
    }

    boolean hasCteProducers() {
        return !cteProducers.isEmpty();
    }

    Map<CTEId, LogicalCTEProducer<?>> cteProducersById() {
        if (cteProducers.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<CTEId, LogicalCTEProducer<?>> byId = new HashMap<>(cteProducers.size());
        for (LogicalCTEProducer<Plan> producer : cteProducers) {
            byId.put(producer.getCteId(), producer);
        }
        return byId;
    }

    /**
     * Wraps {@code root} with {@link LogicalCTEAnchor} nodes for all registered producers in
     * dependency order (earlier producers anchored outermost so later producers may consume them).
     */
    Plan wrapWithCteAnchors(Plan root) {
        Plan current = root;
        for (int i = cteProducers.size() - 1; i >= 0; i--) {
            LogicalCTEProducer<Plan> producer = cteProducers.get(i);
            current = new LogicalCTEAnchor<>(producer.getCteId(), producer, current);
        }
        return current;
    }
}
