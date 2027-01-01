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
import org.apache.doris.catalog.stream.StreamReadMode;
import org.apache.doris.mtmv.BaseTableInfo;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Statement-level input for all internal IVM rewrite flows.
 *
 * <p>The context is installed on the statement and selects which IVM path is active:
 * create when an IVM materialized view is created, normalize when an IVM materialized view is analyzed,
 * incremental when an incremental refresh plan is generated, and partitions or complete when a rebuild plan
 * uses IVM stream scans.
 * It contains rewrite configuration, and one thing the rewrite feeds back: whether a snapshot read of a
 * table the MV does not partition by answered with the image at the stream offset rather than with the
 * table as it is now. A refresh owns one context per statement it runs, so that is where the answer
 * reaches it. Per-statement rewrite artifacts proper are stored in {@link IvmRewriteResult}.
 */
public class IvmRewriteContext {
    private enum Mode {
        /** Normalize an IVM materialized-view query during CREATE MATERIALIZED VIEW. */
        CREATE,
        /** Normalize the materialized-view query and collect its IVM layout metadata. */
        NORMALIZE,
        /** Rewrite the normalized query into an incremental refresh delta plan. */
        INCREMENTAL,
        /** Rebuild selected partitions using the MV's existing layout. */
        PARTITIONS,
        /** Rewrite a complete refresh plan with the IVM full-refresh stream semantics. */
        COMPLETE
    }

    /**
     * How the rewrite result is consumed. {@link #DRY_RUN} only applies to incremental
     * refresh; {@link #EXPLAIN} applies to both incremental and complete refresh and only
     * produces a plan (no execution and no MV data read).
     */
    public enum ExecutionKind {
        /** Real refresh: the rewrite result is executed and written back. */
        EXECUTE,
        /** Dry run: execute the delta query and return its rows, but do not write the MV. */
        DRY_RUN,
        /** Explain: only generate the plan for display. */
        EXPLAIN
    }

    private final Mode mode;
    private final MTMV mtmv;
    // The MTMV object does not exist yet during CREATE, so keep its name separately for diagnostics.
    private final String createMtmvName;
    // Only used by EXPLAIN REFRESH ... ALL (kind == EXPLAIN); false for every other kind.
    private final boolean includeExhaustedStreams;
    private final ExecutionKind executionKind;
    // Present only for DRY_RUN (incremental refresh); empty otherwise.
    private final Optional<IvmDryRunLimit> dryRunLimit;
    private final Map<BaseTableInfo, Set<Long>> fullRefreshResetPartitionIds;
    private final Optional<StreamReadMode> fullRefreshNonPctReadMode;
    // Base partitions the incremental delta may read, per base table. A table that is absent is
    // read in full, so an empty map keeps the unrestricted behaviour. Unlike
    // fullRefreshResetPartitionIds, which names the partitions a partition-based refresh must reset,
    // every entry here is an upper bound on what the delta is allowed to read.
    private final Map<BaseTableInfo, Set<Long>> incrementalScopePartitionIds;
    // Set by MTMVPlanUtil before normalization: true means the MV unique keys include identity key columns.
    // Null when the rewrite context is created outside the analyzeQuery flow.
    private Boolean useFullKeys;
    // Set by MTMVPlanUtil before normalization: true means the MV is built on the unique-key model even
    // where its query would qualify for the append-only detail model. Only creation reads it -- afterwards
    // the model is what the MV's own key type says -- and, like useFullKeys, null outside analyzeQuery.
    private Boolean forceMow;
    // Set by MTMVPlanUtil before normalization: the explicit ivm_minmax_top_k value, null when the
    // property is absent. Normalize resolves the effective capacity (auto 0 for append-only plans,
    // otherwise the default) and records it in resolvedMinMaxTopK.
    private Long minMaxTopK;
    private Long resolvedMinMaxTopK;

    // Pre-allocated sequence prefix for unique-key incremental refreshes (allocated before
    // NereidsPlanner#planWithLock so cloud MetaService RPCs never run while table read locks are held).
    private final OptionalLong sequencePrefix;

    // Whether a read of this statement answered with a base table as of the stream offset, which a snapshot
    // read does for the partitions that hold data the offset has not consumed. Set by the rewrite that binds
    // such a read; read by the refresh that ran it. See MTMVTask#executePartitionBasedRefresh.
    private boolean readFromAStreamOffset;

    private IvmRewriteContext(Mode mode, MTMV mtmv, String createMtmvName, boolean includeExhaustedStreams,
            ExecutionKind executionKind, Optional<IvmDryRunLimit> dryRunLimit,
            Map<BaseTableInfo, Set<Long>> fullRefreshResetPartitionIds,
            Optional<StreamReadMode> fullRefreshNonPctReadMode,
            Map<BaseTableInfo, Set<Long>> incrementalScopePartitionIds,
            OptionalLong sequencePrefix) {
        this.mode = Objects.requireNonNull(mode, "mode can not be null");
        this.mtmv = mode == Mode.CREATE ? mtmv : Objects.requireNonNull(mtmv, "mtmv can not be null");
        this.createMtmvName = createMtmvName;
        this.includeExhaustedStreams = includeExhaustedStreams;
        this.executionKind = Objects.requireNonNull(executionKind, "executionKind can not be null");
        this.dryRunLimit = Objects.requireNonNull(dryRunLimit, "dryRunLimit can not be null");
        Map<BaseTableInfo, Set<Long>> resetPartitionIds = new HashMap<>();
        Objects.requireNonNull(fullRefreshResetPartitionIds, "fullRefreshResetPartitionIds can not be null")
                .forEach((baseTableInfo, partitionIds) -> resetPartitionIds.put(baseTableInfo,
                        Collections.unmodifiableSet(new HashSet<>(partitionIds))));
        this.fullRefreshResetPartitionIds = Collections.unmodifiableMap(resetPartitionIds);
        this.fullRefreshNonPctReadMode = Objects.requireNonNull(
                fullRefreshNonPctReadMode, "fullRefreshNonPctReadMode can not be null");
        Map<BaseTableInfo, Set<Long>> scopePartitionIds = new HashMap<>();
        Objects.requireNonNull(incrementalScopePartitionIds, "incrementalScopePartitionIds can not be null")
                .forEach((baseTableInfo, partitionIds) -> scopePartitionIds.put(baseTableInfo,
                        Collections.unmodifiableSet(new HashSet<>(partitionIds))));
        this.incrementalScopePartitionIds = Collections.unmodifiableMap(scopePartitionIds);
        this.sequencePrefix = Objects.requireNonNull(sequencePrefix, "sequencePrefix can not be null");
    }

    public static IvmRewriteContext create(String mtmvName) {
        return new IvmRewriteContext(Mode.CREATE, null,
                Objects.requireNonNull(mtmvName, "mtmvName can not be null"), false,
                ExecutionKind.EXECUTE, Optional.empty(), Collections.emptyMap(), Optional.empty(),
                Collections.emptyMap(), OptionalLong.empty());
    }

    public static IvmRewriteContext normalize(MTMV mtmv) {
        return new IvmRewriteContext(Mode.NORMALIZE, Objects.requireNonNull(mtmv, "mtmv can not be null"),
                null, false, ExecutionKind.EXECUTE, Optional.empty(), Collections.emptyMap(), Optional.empty(),
                Collections.emptyMap(), OptionalLong.empty());
    }

    public static IvmRewriteContext incremental(MTMV mtmv) {
        return incremental(mtmv, Collections.emptyMap(), OptionalLong.empty());
    }

    /**
     * Incremental refresh whose delta may only read the given base partitions. A base partition
     * outside the scope is read neither through its stream nor through the join-opposite
     * snapshot, so a base partition the MV no longer mirrors cannot produce delta rows that the
     * MV has no target partition for.
     */
    public static IvmRewriteContext incremental(MTMV mtmv, Map<BaseTableInfo, Set<Long>> scopePartitionIds) {
        return incremental(mtmv, scopePartitionIds, OptionalLong.empty());
    }

    public static IvmRewriteContext incremental(MTMV mtmv, Map<BaseTableInfo, Set<Long>> scopePartitionIds,
            OptionalLong sequencePrefix) {
        return new IvmRewriteContext(Mode.INCREMENTAL, Objects.requireNonNull(mtmv, "mtmv can not be null"),
                null, false, ExecutionKind.EXECUTE, Optional.empty(), Collections.emptyMap(), Optional.empty(),
                scopePartitionIds, sequencePrefix);
    }

    /** EXPLAIN REFRESH INCREMENTAL [ALL]: only a plan is produced. */
    public static IvmRewriteContext incrementalExplain(MTMV mtmv, boolean includeExhaustedStreams) {
        return incrementalExplain(mtmv, includeExhaustedStreams, OptionalLong.empty());
    }

    public static IvmRewriteContext incrementalExplain(MTMV mtmv, boolean includeExhaustedStreams,
            OptionalLong sequencePrefix) {
        return new IvmRewriteContext(Mode.INCREMENTAL, Objects.requireNonNull(mtmv, "mtmv can not be null"),
                null, includeExhaustedStreams, ExecutionKind.EXPLAIN,
                Optional.empty(), Collections.emptyMap(), Optional.empty(), Collections.emptyMap(),
                sequencePrefix);
    }

    public static IvmRewriteContext incrementalDryRun(MTMV mtmv, Optional<IvmDryRunLimit> dryRunLimit) {
        return incrementalDryRun(mtmv, dryRunLimit, OptionalLong.empty());
    }

    public static IvmRewriteContext incrementalDryRun(MTMV mtmv, Optional<IvmDryRunLimit> dryRunLimit,
            OptionalLong sequencePrefix) {
        return new IvmRewriteContext(Mode.INCREMENTAL, mtmv, null, false,
                ExecutionKind.DRY_RUN, dryRunLimit, Collections.emptyMap(), Optional.empty(),
                Collections.emptyMap(), sequencePrefix);
    }

    /**
     * EXPLAIN REFRESH COMPLETE: only a plan is produced, and it is the plan a whole-MV COMPLETE
     * refresh runs. That refresh reads its base tables through IVM table streams in RESET mode for
     * the first batch of a whole-MV refresh and for every table it does not partition by, and the
     * full-refresh rewrite reads every stream in this mode under EXPLAIN: one plan stands for the
     * whole refresh, and RESET is the read it starts with. A context that left the mode empty would
     * plan the normalized query over ordinary base scans -- a different plan from the one the
     * refresh executes.
     */
    public static IvmRewriteContext completeExplain(MTMV mtmv) {
        return new IvmRewriteContext(Mode.COMPLETE, Objects.requireNonNull(mtmv, "mtmv can not be null"),
                null, false, ExecutionKind.EXPLAIN, Optional.empty(), Collections.emptyMap(),
                Optional.of(StreamReadMode.RESET), Collections.emptyMap(), OptionalLong.empty());
    }

    public static IvmRewriteContext complete(MTMV mtmv) {
        return new IvmRewriteContext(Mode.COMPLETE, Objects.requireNonNull(mtmv, "mtmv can not be null"),
                null, false, ExecutionKind.EXECUTE, Optional.empty(), Collections.emptyMap(), Optional.empty(),
                Collections.emptyMap(), OptionalLong.empty());
    }

    public static IvmRewriteContext complete(MTMV mtmv,
            Map<BaseTableInfo, Set<Long>> resetPartitionIds,
            StreamReadMode nonPctReadMode) {
        return partitionBased(Mode.COMPLETE, mtmv, resetPartitionIds, nonPctReadMode);
    }

    public static IvmRewriteContext partitions(MTMV mtmv, Map<BaseTableInfo, Set<Long>> resetPartitionIds,
            StreamReadMode nonPctReadMode) {
        return partitionBased(Mode.PARTITIONS, mtmv, resetPartitionIds, nonPctReadMode);
    }

    private static IvmRewriteContext partitionBased(Mode mode, MTMV mtmv,
            Map<BaseTableInfo, Set<Long>> resetPartitionIds, StreamReadMode nonPctReadMode) {
        return new IvmRewriteContext(mode, mtmv, null, false, ExecutionKind.EXECUTE, Optional.empty(),
                resetPartitionIds,
                Optional.of(Objects.requireNonNull(nonPctReadMode, "nonPctReadMode can not be null")),
                Collections.emptyMap(), OptionalLong.empty());
    }

    public boolean isCreate() {
        return mode == Mode.CREATE;
    }

    public boolean isNormalize() {
        return mode == Mode.NORMALIZE;
    }

    public boolean isIncrementalRefresh() {
        return mode == Mode.INCREMENTAL;
    }

    public boolean isPartitionsRefresh() {
        return mode == Mode.PARTITIONS;
    }

    public boolean isCompleteRefresh() {
        return mode == Mode.COMPLETE;
    }

    public boolean isPartitionBasedRefresh() {
        return isCompleteRefresh() || isPartitionsRefresh();
    }

    public MTMV getMtmv() {
        return mtmv;
    }

    public String getMtmvName() {
        return mtmv == null ? createMtmvName : mtmv.getName();
    }

    public boolean isIncludeExhaustedStreams() {
        return includeExhaustedStreams;
    }

    /** True for REFRESH ... INCREMENTAL WITH DRY RUN: the root plan must be a LogicalResultSink. */
    public boolean isDryRun() {
        return executionKind == ExecutionKind.DRY_RUN;
    }

    /** True for EXPLAIN REFRESH (incremental or complete): only the plan is produced. */
    public boolean isExplain() {
        return executionKind == ExecutionKind.EXPLAIN;
    }

    // Present only for DRY_RUN (incremental refresh); empty otherwise.
    public Optional<IvmDryRunLimit> getDryRunLimit() {
        return dryRunLimit;
    }

    /** Pre-allocated sequence prefix for unique-key incremental refreshes, if allocated before planning. */
    public OptionalLong getSequencePrefix() {
        return sequencePrefix;
    }

    public void markReadFromAStreamOffset() {
        this.readFromAStreamOffset = true;
    }

    public boolean isReadFromAStreamOffset() {
        return readFromAStreamOffset;
    }

    public boolean hasFullRefreshStreamScans() {
        return !fullRefreshResetPartitionIds.isEmpty() || fullRefreshNonPctReadMode.isPresent();
    }

    public Optional<Set<Long>> getFullRefreshResetPartitionIds(BaseTableInfo baseTableInfo) {
        return Optional.ofNullable(fullRefreshResetPartitionIds.get(baseTableInfo)).map(HashSet::new);
    }

    /** Empty when the incremental delta is not limited to a partition subset. */
    public Map<BaseTableInfo, Set<Long>> getIncrementalScopePartitionIds() {
        return incrementalScopePartitionIds;
    }

    public Optional<StreamReadMode> getFullRefreshNonPctReadMode() {
        return fullRefreshNonPctReadMode;
    }

    public Boolean getUseFullKeys() {
        return useFullKeys;
    }

    public void setUseFullKeys(boolean useFullKeys) {
        this.useFullKeys = useFullKeys;
    }

    public boolean isForceMow() {
        return forceMow != null && forceMow;
    }

    public void setForceMow(boolean forceMow) {
        this.forceMow = forceMow;
    }

    /**
     * MIN/MAX top-K capacity configured on the MV, or null when {@code ivm_minmax_top_k} is absent.
     *
     * <p>An explicit 0 is meaningful (extreme-only mode), so the absent case is distinct: normalize
     * resolves it from the MV's plan shape (append-only changelog and no outer join) and records the
     * answer in {@link #resolvedMinMaxTopK} so CREATE can persist it.
     */
    public Long getMinMaxTopK() {
        return minMaxTopK;
    }

    public void setMinMaxTopK(Long minMaxTopK) {
        this.minMaxTopK = minMaxTopK;
    }

    /** The capacity normalize actually used for this MV, set once the plan shape is known. */
    public Long getResolvedMinMaxTopK() {
        return resolvedMinMaxTopK;
    }

    public void setResolvedMinMaxTopK(Long resolvedMinMaxTopK) {
        this.resolvedMinMaxTopK = resolvedMinMaxTopK;
    }
}
