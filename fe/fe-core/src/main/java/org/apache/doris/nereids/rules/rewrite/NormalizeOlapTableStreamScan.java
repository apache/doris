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

import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.OlapTableWrapper.PartitionScanState;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.mtmv.ivm.IvmRewriteContext;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DictGet;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DictGetMany;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromMicrosecond;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromMillisecond;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromSecond;
import org.apache.doris.nereids.trees.expressions.functions.scalar.FromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.HourFromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MicroSecondTimestamp;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MicrosecondFromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MilliSecondTimestamp;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MinuteFromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SecondFromUnixtime;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SecondTimestamp;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ToIso8601;
import org.apache.doris.nereids.trees.expressions.functions.scalar.UnixTimestamp;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PreAggStatus;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.commons.collections4.CollectionUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 1. remove STREAM_CHANGE_TYPE_VIRTUAL_COLUMN / STREAM_SEQ_VIRTUAL_COLUMN / STREAM_LSN_VIRTUAL_COLUMN
 * from olap table stream scan output with alias projection
 * 2. add delete sign column if unique base table
 */
public class NormalizeOlapTableStreamScan extends OneRewriteRuleFactory {
    @Override
    public Rule build() {
        return logicalOlapTableStreamScan()
                .thenApply(ctx -> normalize(ctx.root, ctx.cascadesContext))
                .toRule(RuleType.NORMALIZE_OlAP_TABLE_STREAM_SCAN);
    }

    private static Expression buildChangeTypeExpr(Slot opSlot) {
        return new CaseWhen(ImmutableList.of(
                new WhenClause(new EqualTo(opSlot, new BigIntLiteral(ChangelogUtils.CHANGE_TYPE_APPEND)),
                        new VarcharLiteral("APPEND")),
                new WhenClause(new EqualTo(opSlot, new BigIntLiteral(ChangelogUtils.CHANGE_TYPE_DELETE)),
                        new VarcharLiteral("DELETE")),
                new WhenClause(new EqualTo(opSlot, new BigIntLiteral(ChangelogUtils.CHANGE_TYPE_UPDATE_BEFORE)),
                        new VarcharLiteral("UPDATE_BEFORE")),
                new WhenClause(new EqualTo(opSlot, new BigIntLiteral(ChangelogUtils.CHANGE_TYPE_UPDATE_AFTER)),
                        new VarcharLiteral("UPDATE_AFTER"))), new VarcharLiteral("UNKNOWN"));
    }

    private static boolean isStreamVirtualSlot(Slot slot, Column virtualColumn) {
        return slot instanceof SlotReference
                && ((SlotReference) slot).getOriginalColumn().isPresent()
                && ((SlotReference) slot).getOriginalColumn().get().equals(virtualColumn);
    }

    private Plan normalize(LogicalOlapTableStreamScan scan, CascadesContext cascadesContext) {
        // short-cut for empty partition
        if (scan.getSelectedPartitionIds().isEmpty()) {
            return new LogicalEmptyRelation(cascadesContext.getStatementContext().getNextRelationId(),
                    scan.getOutput());
        }
        if (scan.isReset()) {
            return makeResetOlapFullScan(scan, cascadesContext);
        }
        if (scan.isSnapshot()) {
            return makeSnapshotScan(scan, cascadesContext);
        }
        return makeTableStreamScan(scan, cascadesContext);
    }

    /**
     * Build a projection list that exposes the columns of {@code wantedSlots} (slots taken from the
     * original stream scan output) on top of the rewritten child whose output is {@code childOutput}.
     */
    private List<NamedExpression> mapOriginOutputFromChild(List<Slot> wantedSlots, List<Slot> childOutput,
                                                           boolean useOriginalExprIds) {
        Map<String, Slot> childSlotByName = new HashMap<>();
        for (Slot slot : childOutput) {
            childSlotByName.put(slot.getName(), slot);
        }
        List<NamedExpression> project = new ArrayList<>(wantedSlots.size());
        for (Slot wanted : wantedSlots) {
            Slot match = childSlotByName.get(wanted.getName());
            Preconditions.checkArgument(match != null,
                    "column %s not found in child output", wanted.getName());
            if (useOriginalExprIds) {
                project.add(new Alias(wanted.getExprId(), match, wanted.getName()));
            } else {
                project.add(new Alias(match, wanted.getName()));
            }
        }
        return project;
    }

    // project from child slots to origin output slots with new expr ids
    private Plan projectFromOriginSlots(Plan plan, List<Slot> originSlots) {
        return new LogicalProject<>(mapOriginOutputFromChild(originSlots, plan.getOutput(), false), plan);
    }

    // project to origin output slots with original expr ids. always add the project before final normalize output
    private Plan projectToOriginSlots(Plan plan, List<Slot> originSlots) {
        return new LogicalProject<>(mapOriginOutputFromChild(originSlots, plan.getOutput(), true), plan);
    }

    /**
     * Build an incremental scan reading row-level changes from base table changelog for the given
     * partitions and their {@code offsetMap} ((startTso, endTso) per partition).
     *
     * <p>The changelog scan is wrapped by {@link OlapChangelogTableWrapper} and marked as INCREMENTAL_READ.
     * {@code streamScanType} decides which changelog rows are emitted:
     * APPEND_ONLY keeps only APPEND rows; MIN_DELTA/DETAIL keep the raw change rows.
     *
     * <p>{@code isIncremental} distinguishes the two callers:
     * <ul>
     *   <li>true  — normal stream consumption: map the changelog op/timestamp/lsn columns into the
     *               stream virtual columns STREAM_CHANGE_TYPE_COL / STREAM_SEQ_COL / STREAM_LSN_COL.</li>
     *   <li>false — snapshot rebuild: only keep DELETE &amp; UPDATE_BEFORE rows so they can be added
     *               back to reconstruct the "before" image at the snapshot point.</li>
     * </ul>
     */
    private Plan makeIncrementalScanFromChangelog(CascadesContext cascadesContext, LogicalOlapTableStreamScan scan,
                                               List<Long> selectedPartitionIds,
                                               OlapTable baseTable, Map<Long, Pair<Long, Long>> offsetMap,
                                               BaseTableStream.StreamScanType streamScanType, List<Slot> originSlots,
                                               List<Slot> notVirtualSlots, boolean isIncremental) {
        offsetMap = applyChangelogTtl(cascadesContext, baseTable, offsetMap, streamScanType);
        // remap scan from changelog
        OlapTableStreamWrapper streamWrapper = scan.getTable();
        // The change rows of the range, which neither the changelog index nor the base table
        // reports. See StreamRowCountEstimator.
        Map<Long, Long> rowCountEstimates = streamWrapper.estimateChangelogRead(
                selectedPartitionIds, offsetMap, streamScanType);
        OlapChangelogTableWrapper table =
                OlapChangelogTableWrapper.forStream(baseTable, makePartitionScanStates(
                        streamWrapper, selectedPartitionIds, offsetMap, rowCountEstimates));
        Map<String, String> scanParams = new HashMap<>();
        scanParams.put(OlapScanNode.OLAP_INCREMENT_TYPE, streamScanType.toString());
        // For IVM incremental MIN_DELTA scans (never historical snapshot rebuild), only compare
        // projected/filtered columns so wide tables can prune unreferenced columns and skip
        // UPDATEs that only touch unreferenced columns. Keep full MIN_DELTA when the view
        // allows/contains volatile expressions (e.g. UUID()) so updates to unprojected columns
        // still refresh the volatile output.
        if (isIncremental && streamScanType == BaseTableStream.StreamScanType.MIN_DELTA
                && cascadesContext.getStatementContext().isIvmMTMVRewrite()
                && !shouldKeepFullMinDelta(cascadesContext)) {
            scanParams.put(OlapScanNode.OLAP_PROJECTED_MIN_DELTA, "true");
        }
        LogicalOlapScan newScan = new LogicalOlapScan(cascadesContext.getStatementContext().getNextRelationId(),
                table, scan.qualified(), selectedPartitionIds, ImmutableList.of(),
                new ArrayList<>(), scan.getTableSample(), ImmutableList.of(),
                Optional.of(new TableScanParams(TableScanParams.INCREMENTAL_READ, scanParams, Lists.newArrayList())));
        Plan plan = newScan;
        List<Slot> changelogOutputSlots = newScan.getOutput();
        // project stream virtual slot from changelog
        Slot opSlot = null;
        Slot seqSlot = null;
        Slot lsnSlot = null;
        for (int i = 0; i < changelogOutputSlots.size(); i++) {
            if (changelogOutputSlots.get(i).getName().equals(Column.CHANGELOG_TSO_COL)) {
                seqSlot = changelogOutputSlots.get(i);
            } else if (changelogOutputSlots.get(i).getName().equals(Column.CHANGELOG_LSN_COL)) {
                lsnSlot = changelogOutputSlots.get(i);
            } else if (changelogOutputSlots.get(i).getName().equals(Column.CHANGELOG_OP_COL)) {
                opSlot = changelogOutputSlots.get(i);
            }
        }
        if (streamScanType.equals(BaseTableStream.StreamScanType.APPEND_ONLY)) {
            // filter append-only operation if needed
            Preconditions.checkArgument(opSlot != null);
            plan = new LogicalFilter<>(ImmutableSet.of(new EqualTo(opSlot,
                    new BigIntLiteral(ChangelogUtils.CHANGE_TYPE_APPEND))), plan);
        }
        List<NamedExpression> project = mapOriginOutputFromChild(notVirtualSlots, changelogOutputSlots, false);
        if (isIncremental) {
            // replace stream virtual column with alias slot reference
            for (Slot slot : originSlots) {
                if (isStreamVirtualSlot(slot, Column.STREAM_CHANGE_TYPE_VIRTUAL_COLUMN)) {
                    project.add(new Alias(StatementScopeIdGenerator.newExprId(), buildChangeTypeExpr(opSlot),
                            Column.STREAM_CHANGE_TYPE_COL));
                } else if (isStreamVirtualSlot(slot, Column.STREAM_SEQ_VIRTUAL_COLUMN)) {
                    Preconditions.checkArgument(seqSlot != null, "Commit tso column not found in changelog output");
                    project.add(new Alias(StatementScopeIdGenerator.newExprId(), seqSlot, Column.STREAM_SEQ_COL));
                } else if (isStreamVirtualSlot(slot, Column.STREAM_LSN_VIRTUAL_COLUMN)) {
                    Preconditions.checkArgument(lsnSlot != null, "Row lsn column not found in changelog output");
                    project.add(new Alias(StatementScopeIdGenerator.newExprId(), lsnSlot, Column.STREAM_LSN_COL));
                }
            }
        } else {
            // only filter delete & update before rows for building before snapshot image
            Preconditions.checkArgument(opSlot != null);
            Expression opFilter = new InPredicate(opSlot, ImmutableList.of(
                    new BigIntLiteral(ChangelogUtils.CHANGE_TYPE_DELETE),
                    new BigIntLiteral(ChangelogUtils.CHANGE_TYPE_UPDATE_BEFORE)));
            plan = new LogicalFilter<>(ImmutableSet.of(opFilter), plan);
        }
        return new LogicalProject<>(project, plan);
    }

    private Map<Long, Pair<Long, Long>> applyChangelogTtl(CascadesContext cascadesContext, OlapTable table,
            Map<Long, Pair<Long, Long>> offsetMap, BaseTableStream.StreamScanType scanType) {
        if (!table.hasChangelogTtl()) {
            return offsetMap;
        }
        long cutoffTso = TSOTimestamp.calculateCutoff(
                cascadesContext.getStatementContext().getChangelogReferenceTso(),
                table.getChangelogConfig().getTtlSeconds());
        // An expired start is rejected for MIN_DELTA and clipped to the first retained TSO otherwise. An IVM read
        // rejects it whatever its scan type: a duplicate-key base table is read APPEND_ONLY, and a clipped start
        // would skip the rows written between the offset and the cutoff while the refresh succeeds. The rejection
        // is what sends the refresh to COMPLETE. A user stream keeps what its scan type does.
        boolean rejectExpiredStart = scanType == BaseTableStream.StreamScanType.MIN_DELTA
                || cascadesContext.getStatementContext().isIvmMTMVRewrite();
        return offsetMap.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, entry -> {
            Pair<Long, Long> range = entry.getValue();
            return Pair.of(ChangelogUtils.effectiveStartTso(range.first, cutoffTso,
                    range.first != null && rejectExpiredStart), range.second);
        }));
    }

    /**
     * Reset mode: the stream is (re)initialized to a full snapshot of the base table, so we simply
     * do a full olap scan over the base table (with full schema) and project back to the origin
     * stream output slots. No changelog / virtual columns are involved.
     */
    private Plan makeResetOlapFullScan(LogicalOlapTableStreamScan scan, CascadesContext cascadesContext) {
        // make olap scan on base table
        OlapTableStreamWrapper streamWrapper = scan.getTable();
        OlapTable baseTable = streamWrapper.getBaseTable();
        Plan plan = makeOlapScanOnBaseTable(scan, cascadesContext, baseTable, scan.getSelectedPartitionIds());
        return projectToOriginSlots(plan, scan.getOutput());
    }

    /**
     * Snapshot mode: read a consistent snapshot of the stream at its consumption point.
     *
     * <p>For DUP_KEYS tables the snapshot can be rebuilt directly from the base table using the
     * historical partition offsets.
     *
     * <p>For unique/agg tables partitions are split into two groups:
     * <ul>
     *   <li>normal partitions — no new data after the snapshot point, scanned from base table as-is;</li>
     *   <li>rebuild partitions — have newer data after the snapshot point, so the snapshot image is
     *       reconstructed by scanning the base table (rows with commit tso &lt;= consumption tso) and
     *       adding back the DELETE / UPDATE_BEFORE rows from changelog.</li>
     * </ul>
     * The two parts are unioned and projected back to the origin output slots.
     */
    private Plan makeSnapshotScan(LogicalOlapTableStreamScan scan, CascadesContext cascadesContext) {
        List<Long> selectedPartitionIds = scan.getSelectedPartitionIds();
        OlapTableStreamWrapper streamWrapper = scan.getTable();
        OlapTable baseTable = streamWrapper.getBaseTable();
        List<Slot> originSlots = scan.getOutput();
        // What this read is about to answer with is recorded here, where the plan is final and the read states
        // are in place, and before the read is built: the refresh that reads it back may not record a
        // partition it replaced from an answer that is not the table as it is now as caught up -- what it
        // wrote is that answer, and the delta that follows is what brings the table up to date for it. See
        // MTMVTask#executePartitionBasedRefresh.
        //
        // Asked with the partitions the scan selected, before the filter below drops the ones with no
        // consumption baseline. Those are partitions this read leaves out although they may hold rows by now,
        // and what the question is about is what the answer is missing -- so the filtering has to be the
        // wrapper's own, which sees what it dropped. Handed the filtered list, it would be asked about a read
        // that left nothing out.
        if (!streamWrapper.answersWithTheCurrentTable(selectedPartitionIds)) {
            cascadesContext.getStatementContext().getIvmRewriteContext()
                    .ifPresent(IvmRewriteContext::markReadFromAStreamOffset);
        }
        selectedPartitionIds = streamWrapper.filterConsumedPartitionIds(selectedPartitionIds);
        if (baseTable.getKeysType().equals(KeysType.DUP_KEYS)) {
            // dup key table can just rebuild from base table
            Map<Long, Pair<Long, Long>> partitionOffsetMap =
                    streamWrapper.getHistoryPartitionOffsets(selectedPartitionIds);
            OlapTableWrapper table = new OlapTableWrapper(baseTable, makePartitionScanStates(
                    streamWrapper, selectedPartitionIds, partitionOffsetMap,
                    streamWrapper.estimateSnapshotRead(selectedPartitionIds)));
            return projectToOriginSlots(makeOlapScanOnBaseTable(scan, cascadesContext, table, selectedPartitionIds),
                    originSlots);
        }
        // normal partition has no new data after snapshot, scan base table directly
        List<Long> normalPartitionIds = streamWrapper.filterNormalSnapshotPartitionIds(selectedPartitionIds);
        Set<Long> normalPartitionIdSet = ImmutableSet.copyOf(normalPartitionIds);
        // rebuild partition has new data after snapshot, need to rebuild
        List<Long> rebuildPartitionIds =
                selectedPartitionIds.stream()
                        .filter(id -> !normalPartitionIdSet.contains(id)).collect(ImmutableList.toImmutableList());
        Plan normalPlan = null;
        Plan rebuildPlan = null;
        if (!normalPartitionIds.isEmpty()) {
            normalPlan = makeOlapScanOnBaseTable(scan, cascadesContext, baseTable, normalPartitionIds);
        }
        if (!rebuildPartitionIds.isEmpty()) {
            // base table scan part
            // build base table offset
            // for row commit tso <= consumption tso we scan from base table
            Map<Long, Pair<Long, Long>> partitionOffsetMap =
                    streamWrapper.getHistoryPartitionOffsets(rebuildPartitionIds);
            OlapTableWrapper table = new OlapTableWrapper(baseTable, makePartitionScanStates(
                    streamWrapper, rebuildPartitionIds, partitionOffsetMap, Collections.emptyMap()));
            Plan basePartPlan = makeOlapScanOnBaseTable(scan, cascadesContext, table, rebuildPartitionIds);
            // we rebuild by add back updated & deleted rows from changelog
            Plan changelogPartPlan = makeIncrementalScanFromChangelog(cascadesContext, scan, rebuildPartitionIds,
                    baseTable, streamWrapper.getPartitionOffsets(rebuildPartitionIds),
                    BaseTableStream.StreamScanType.MIN_DELTA, originSlots, originSlots, false);
            rebuildPlan = combineTwoPlan(cascadesContext, basePartPlan, changelogPartPlan, originSlots);
        }
        return projectToOriginSlots(combineTwoPlan(cascadesContext, normalPlan, rebuildPlan, originSlots), originSlots);
    }

    private Map<Long, PartitionScanState> makePartitionScanStates(OlapTableStreamWrapper wrapper,
            List<Long> partitionIds, Map<Long, Pair<Long, Long>> offsets, Map<Long, Long> rowCountEstimates) {
        Map<Long, PartitionScanState> states = Maps.newHashMapWithExpectedSize(partitionIds.size());
        for (Long id : partitionIds) {
            Long visibleVersion = wrapper.hasCloudReadStates()
                    ? Preconditions.checkNotNull(wrapper.getCloudReadState(id),
                            "Cloud Table Stream read state is missing for partition %s", id).getVisibleVersion()
                    : null;
            states.put(id, new PartitionScanState(offsets.get(id), visibleVersion, rowCountEstimates.get(id)));
        }
        return states;
    }

    private Plan makeOlapScanOnBaseTable(LogicalOlapTableStreamScan scan, CascadesContext cascadesContext,
                                         OlapTable baseTable, List<Long> partitionIds) {
        if (scan.getTable().hasCloudReadStates() && !(baseTable instanceof OlapTableWrapper)) {
            baseTable = new OlapTableWrapper(baseTable, makePartitionScanStates(
                    scan.getTable(), partitionIds, Collections.emptyMap(), Collections.emptyMap()));
        }
        LogicalOlapScan baseScan = new LogicalOlapScan(cascadesContext.getStatementContext().getNextRelationId(),
                baseTable, scan.qualified(), partitionIds, scan.getSelectedTabletIds(),
                new ArrayList<>(), scan.getTableSample(), ImmutableList.of());
        Plan plan = baseScan;
        Slot deleteSlot = null;
        List<Slot> baseOutputSlots = baseScan.getOutput();
        for (Slot slot : baseOutputSlots) {
            if (slot.getName().equals(Column.DELETE_SIGN)) {
                deleteSlot = slot;
            }
            if (deleteSlot != null) {
                break;
            }
        }
        if (deleteSlot != null) {
            Expression conjunct = new EqualTo(deleteSlot, new TinyIntLiteral((byte) 0));
            if (!scan.getTable().getEnableUniqueKeyMergeOnWrite()) {
                plan = baseScan.withPreAggStatus(PreAggStatus.off(
                        Column.DELETE_SIGN + " is used as conjuncts."));
            }
            plan = new LogicalFilter<>(ImmutableSet.of(conjunct), plan);
        }
        return plan;
    }

    /**
     * Normal stream consumption: emit the incremental changes since the last consumed offset.
     *
     * <p>Selected partitions are split into:
     * <ul>
     *   <li>historical partitions — never consumed history data; scanned from the base table and all
     *       rows are treated as APPEND (change type = "APPEND", seq = commit tso, lsn = row lsn). An IVM
     *       read adds the incremental partitions that have no consumption baseline;</li>
     *   <li>incremental partitions — read row-level changes from changelog via
     *       {@link #makeIncrementalScanFromChangelog}.</li>
     * </ul>
     * The two plans are unioned. {@code notVirtualSlots} are the origin output slots excluding
     * stream virtual columns (STREAM_CHANGE_TYPE / STREAM_SEQ / STREAM_LSN), which are filled separately.
     */
    private Plan makeTableStreamScan(LogicalOlapTableStreamScan scan, CascadesContext cascadesContext) {
        OlapTableStreamWrapper streamWrapper = scan.getTable();
        OlapTable baseTable = streamWrapper.getBaseTable();
        List<Long> historicalPartitionIds = streamWrapper.filterHistoryPartitionIds(scan.getSelectedPartitionIds());
        List<Long> incrementalPartitionIds =
                streamWrapper.filterIncrementalPartitionIds(scan.getSelectedPartitionIds());
        if (cascadesContext.getStatementContext().isIvmMTMVRewrite()) {
            // A partition with no consumption baseline -- added after the stream was created, or still empty when
            // the stream was created and whenever it was consumed -- has none of its rows in the MV yet. Read from
            // its changelog, it would be read from the first retained TSO, and the rows older than the TTL would
            // be left out while the refresh succeeds. An IVM read takes such a partition from the base table, the
            // way it takes a historical one. A user stream keeps reading the changelog it retains.
            Set<Long> consumedIds = ImmutableSet.copyOf(
                    streamWrapper.filterConsumedPartitionIds(incrementalPartitionIds));
            historicalPartitionIds = ImmutableList.<Long>builder()
                    .addAll(historicalPartitionIds)
                    .addAll(incrementalPartitionIds.stream().filter(id -> !consumedIds.contains(id)).iterator())
                    .build();
            incrementalPartitionIds = incrementalPartitionIds.stream()
                    .filter(consumedIds::contains)
                    .collect(ImmutableList.toImmutableList());
        }
        Plan historyPlan = null;
        Plan incrementalPlan = null;
        List<Slot> originSlots = scan.getOutput();
        // notVirtualSlots = originSlots - stream virtual columns
        List<Slot> notVirtualSlots = originSlots.stream()
                .filter(slot -> !isStreamVirtualSlot(slot, Column.STREAM_CHANGE_TYPE_VIRTUAL_COLUMN))
                .filter(slot -> !isStreamVirtualSlot(slot, Column.STREAM_SEQ_VIRTUAL_COLUMN))
                .filter(slot -> !isStreamVirtualSlot(slot, Column.STREAM_LSN_VIRTUAL_COLUMN))
                .collect(ImmutableList.toImmutableList());

        // history plan
        if (!historicalPartitionIds.isEmpty()) {
            // for not consume history partition we just scan base table
            Plan plan = makeOlapScanOnBaseTable(scan, cascadesContext, baseTable, historicalPartitionIds);
            List<Slot> baseOutputSlots = plan.getOutput();
            Slot tsoSlot = null;
            Slot lsnSlot = null;
            for (Slot slot : baseOutputSlots) {
                if (slot.getName().equals(Column.COMMIT_TSO_COL)) {
                    tsoSlot = slot;
                } else if (slot.getName().equals(Column.ROW_LSN_COL)) {
                    lsnSlot = slot;
                }
                if (tsoSlot != null && lsnSlot != null) {
                    break;
                }
            }
            Preconditions.checkArgument(tsoSlot != null, "Commit tso column not found in base table output");
            if (baseTable.hasRowLsnColumn()) {
                Preconditions.checkArgument(lsnSlot != null, "Row lsn column not found in base table output");
            }
            List<NamedExpression> project = mapOriginOutputFromChild(notVirtualSlots, baseOutputSlots, false);
            for (Slot slot : originSlots) {
                if (isStreamVirtualSlot(slot, Column.STREAM_CHANGE_TYPE_VIRTUAL_COLUMN)) {
                    project.add(new Alias(StatementScopeIdGenerator.newExprId(), new VarcharLiteral("APPEND"),
                            Column.STREAM_CHANGE_TYPE_COL));
                }
                if (isStreamVirtualSlot(slot, Column.STREAM_SEQ_VIRTUAL_COLUMN)) {
                    project.add(new Alias(StatementScopeIdGenerator.newExprId(), tsoSlot, Column.STREAM_SEQ_COL));
                }
                if (isStreamVirtualSlot(slot, Column.STREAM_LSN_VIRTUAL_COLUMN)) {
                    project.add(new Alias(StatementScopeIdGenerator.newExprId(), lsnSlot, Column.STREAM_LSN_COL));
                }
            }
            historyPlan = new LogicalProject<>(project, plan);
        }

        // incremental plan
        if (!incrementalPartitionIds.isEmpty()) {
            // remap scan from changelog
            incrementalPlan = makeIncrementalScanFromChangelog(cascadesContext, scan, incrementalPartitionIds,
                    baseTable, streamWrapper.getPartitionOffsets(incrementalPartitionIds),
                    streamWrapper.getStreamScanType(), originSlots, notVirtualSlots, true);
        }

        return projectToOriginSlots(combineTwoPlan(cascadesContext, historyPlan, incrementalPlan, originSlots),
                originSlots);
    }

    private Plan combineTwoPlan(CascadesContext cascadesContext, Plan plan0, Plan plan1, List<Slot> originSlots) {
        if (plan0 == null && plan1 == null) {
            return new LogicalEmptyRelation(cascadesContext.getStatementContext().getNextRelationId(),
                    originSlots);
        } else if (plan0 == null) {
            return plan1;
        } else if (plan1 == null) {
            return plan0;
        }
        return makeUnionPlan(plan0, plan1, originSlots);
    }

    private Plan makeUnionPlan(Plan child0, Plan child1, List<Slot> originSlots) {
        child0 = projectFromOriginSlots(child0, originSlots);
        child1 = projectFromOriginSlots(child1, originSlots);
        // return union plan
        List<Plan> children = Lists.newArrayList(child0, child1);
        return new LogicalUnion(Qualifier.ALL,
                originSlots.stream().map(NamedExpression.class::cast).collect(Collectors.toList()),
                children.stream()
                        .map(plan -> plan.getOutput().stream()
                                .map(slot -> (SlotReference) slot.toSlot())
                                .collect(Collectors.toList()))
                        .collect(Collectors.toList()),
                ImmutableList.of(),
                false,
                children);
    }

    private boolean shouldKeepFullMinDelta(CascadesContext cascadesContext) {
        if (cascadesContext.getStatementContext().hasNondeterministic()) {
            return true;
        }
        boolean keepByMtmvProps = cascadesContext.getStatementContext().getIvmRewriteContext()
                .map(ctx -> ctx.getMtmv() != null
                        && ((ctx.getMtmv().getMvProperties() != null
                                && Boolean.parseBoolean(ctx.getMtmv().getMvProperties().get(
                                        PropertyAnalyzer.PROPERTIES_ENABLE_NONDETERMINISTIC_FUNCTION)))
                                || !CollectionUtils.isEmpty(ctx.getMtmv().getExcludedTriggerTables())))
                .orElse(false);
        if (keepByMtmvProps) {
            return true;
        }
        Plan plan = cascadesContext.getRewritePlan();
        if (plan == null) {
            return false;
        }
        boolean[] keepFull = {false};
        plan.foreach(node -> {
            if (keepFull[0] || !(node instanceof Plan)) {
                return;
            }
            for (Expression expr : ((Plan) node).getExpressions()) {
                if (expr.anyMatch(NormalizeOlapTableStreamScan::expressionRequiresFullMinDelta)) {
                    keepFull[0] = true;
                    return;
                }
            }
        });
        return keepFull[0];
    }

    private static boolean expressionRequiresFullMinDelta(Object obj) {
        if (!(obj instanceof Expression)) {
            return false;
        }
        Expression expr = (Expression) obj;
        // Dictionary lookups depend on external dictionary versions outside the fact table's columns.
        if (expr instanceof DictGet || expr instanceof DictGetMany) {
            return true;
        }
        // Execution-timezone-dependent expressions can change output when global timezone changes
        // between baseline and incremental refreshes even if projected columns are unchanged.
        if (expr instanceof FromUnixtime || expr instanceof UnixTimestamp
                || expr instanceof FromSecond || expr instanceof FromMillisecond
                || expr instanceof FromMicrosecond || expr instanceof HourFromUnixtime
                || expr instanceof MinuteFromUnixtime || expr instanceof SecondFromUnixtime
                || expr instanceof MicrosecondFromUnixtime || expr instanceof SecondTimestamp
                || expr instanceof MilliSecondTimestamp || expr instanceof MicroSecondTimestamp
                || expr instanceof ToIso8601 || expr.getDataType() instanceof TimeStampTzType) {
            return true;
        }
        // Bitwise float comparison in projected MIN_DELTA can emit signed-zero flips (+0.0 -> -0.0)
        // that full MIN_DELTA suppresses; for floating-point SUM/AVG, re-emitting an unchanged +Inf
        // in another column produces (-Inf + +Inf = NaN).
        if ((expr instanceof Sum || expr instanceof Avg)
                && !expr.children().isEmpty()
                && expr.child(0).getDataType().isFloatLikeType()) {
            return true;
        }
        return false;
    }
}
