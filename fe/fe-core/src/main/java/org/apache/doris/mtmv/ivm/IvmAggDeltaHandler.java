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
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.catalog.stream.StreamReadMode;
import org.apache.doris.common.Config;
import org.apache.doris.mtmv.BaseColInfo;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVPartitionUtil;
import org.apache.doris.mtmv.ivm.agg.IvmAggApplyContext;
import org.apache.doris.mtmv.ivm.agg.IvmAggDeltaSlotRef;
import org.apache.doris.mtmv.ivm.agg.IvmAggExpressionBuilder;
import org.apache.doris.mtmv.ivm.agg.IvmAggFunctionRegistry;
import org.apache.doris.mtmv.ivm.agg.IvmAggMeta;
import org.apache.doris.mtmv.ivm.agg.IvmAggTarget;
import org.apache.doris.nereids.rules.analysis.BindRelation;
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.LessThanEqual;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PreAggStatus;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.VarcharType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.commons.collections4.CollectionUtils;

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
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Aggregate delta rewrite handler for IVM.
 *
 * <p>Non-aggregate nodes are handled by the linear and outer-join handlers. Aggregate
 * nodes return an apply plan from {@link #rewriteAggregate(LogicalAggregate,
 * IvmDeltaRewriteVisitor, IvmIncrRefreshContext)} with aggregate-level dml_factor and sequence slots.
 *
 * <p>Handles single-table aggregate MVs with count/sum/avg/min/max.
 * Min/max use an assert_true guard: if a deleted row matches the current extreme,
 * execution fails with a reason that requires full refresh recovery.
 *
 * <h3>Overall flow</h3>
 * <ol>
 *   <li><b>Delta sub-plan</b>: transforms the normalized aggregate into a signed delta aggregate
 *       where each output is weighted by {@code dml_factor} (+1 for inserts, -1 for deletes).</li>
 *   <li><b>Apply plan</b>: RIGHT JOINs the MV's current state against the delta on {@code row_id},
 *       computes new hidden states (COALESCE(old,0) + delta), derives visible values, and
 *       maps the final row state to {@code __DORIS_IVM_DML_FACTOR_COL__}.</li>
 *   <li><b>Insert command</b>: wraps the result in an {@code InsertIntoTableCommand} that writes
 *       back to the MV via MOW upsert semantics.</li>
 * </ol>
 *
 * <h3>Visitor integration</h3>
 * <p>The visitor dispatches to {@code rewriteAggregate}, which recursively rewrites its child before building
 * delta + apply. Projects above the aggregate are then handled by the linear handler like other normalized projects.
 */
class IvmAggDeltaHandler {

    private final IvmDeltaRewriteHelper helper = IvmDeltaRewriteHelper.INSTANCE;
    private final IvmAggFunctionRegistry aggFunctionRegistry = IvmAggFunctionRegistry.INSTANCE;
    private final IvmAggExpressionBuilder aggExpressionBuilder = IvmAggExpressionBuilder.INSTANCE;

    /**
     * Intermediate result from {@link #buildDeltaSubPlan}.
     * Carries the delta aggregate project plus slot mappings needed by {@link #buildApplyPlan}.
     */
    static final class DeltaPlanParts {
        /** Top project above the delta aggregate: [row_id, group_keys, delta_agg_outputs...] */
        private final LogicalProject<?> topDeltaProject;
        /** Row-id slot from the top project (hash of group keys, or 0 for scalar). */
        private final Slot rowIdSlot;
        /** Delta group-count slot resolved from topDeltaProject output. */
        private final Slot deltaGroupCountSlot;
        /** Per-target delta slots consumed by aggregate function processors during apply. */
        private final Map<IvmAggDeltaSlotRef, Slot> applyDeltaSlots;
        /**
         * Group key slots resolved from the topDeltaProject output, ordered like
         * {@link IvmAggMeta#getGroupKeySlots()}. Same-named keys (e.g. l.id and r.id after
         * a join) must be addressed by position/identity through this list, never by name.
         */
        private final List<Slot> deltaGroupKeySlots;
        /** First-match ExprId-keyed view of {@link #deltaGroupKeySlots} for O(1) identity lookups. */
        private final Map<ExprId, Slot> deltaGroupKeySlotsByExprId;
        /**
         * Name-keyed view of {@link #deltaGroupKeySlots}; with same-named group keys the map
         * keeps only the last slot, so it is only usable when all key names are distinct.
         */
        private final Map<String, Slot> groupKeySlotsByName;

        private DeltaPlanParts(LogicalProject<?> topDeltaProject, Slot rowIdSlot, Slot deltaGroupCountSlot,
                Map<IvmAggDeltaSlotRef, Slot> applyDeltaSlots, List<Slot> deltaGroupKeySlots,
                Map<ExprId, Slot> deltaGroupKeySlotsByExprId, Map<String, Slot> groupKeySlotsByName) {
            this.topDeltaProject = topDeltaProject;
            this.rowIdSlot = rowIdSlot;
            this.deltaGroupCountSlot = deltaGroupCountSlot;
            this.applyDeltaSlots = applyDeltaSlots;
            this.deltaGroupKeySlots = deltaGroupKeySlots;
            this.deltaGroupKeySlotsByExprId = deltaGroupKeySlotsByExprId;
            this.groupKeySlotsByName = groupKeySlotsByName;
        }
    }

    /**
     * Rewrites an aggregate subtree for IVM delta refresh.
     *
     * <p>Recursively rewrites the child where dml_factor is injected. When the child has no pending delta,
     * the aggregate also has no delta.
     */
    Optional<IvmDeltaRewriteResult> rewriteAggregate(LogicalAggregate<? extends Plan> agg,
            IvmDeltaRewriteVisitor visitor, IvmIncrRefreshContext context) {
        Optional<IvmDeltaRewriteResult> childResult = agg.child().accept(visitor, context);
        if (!childResult.isPresent()) {
            return Optional.empty();
        }
        IvmRewriteResult rewriteResult = context.getRewriteResult();
        if (rewriteResult == null) {
            throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                    "IVM agg delta rewrite requires normalize result");
        }
        IvmAggMeta aggMeta = rewriteResult.getAggMeta();
        if (aggMeta == null) {
            throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                    "IVM agg delta rewrite requires aggregate metadata");
        }
        DeltaPlanParts delta = buildDeltaSubPlan(agg, childResult.get(), aggMeta);
        LogicalProject<?> applyProject = buildApplyPlan(
                agg, delta, aggMeta, context, visitor.getRewriteState(), childResult.get().maxDeltaIndex);
        Slot dmlFactorSlot = helper.findSlotByName(applyProject.getOutput(), Column.IVM_DML_FACTOR_COL);
        Slot sequenceSlot = helper.findSlotByName(applyProject.getOutput(), Column.SEQUENCE_COL);
        // The states the apply computes but the aggregate schema does not carry (the derived
        // MIN/MAX bound). A project above this plan must not re-derive them.
        Set<String> aggregateOutputNames = agg.getOutput().stream()
                .map(Slot::getName)
                .collect(Collectors.toSet());
        Set<String> ownedHiddenStateNames = aggMeta.getAggTargets().stream()
                .flatMap(target -> target.getHiddenStateSlots().values().stream())
                .map(Slot::getName)
                .filter(name -> !aggregateOutputNames.contains(name))
                .collect(Collectors.toSet());
        return Optional.of(new IvmDeltaRewriteResult(applyProject, dmlFactorSlot, sequenceSlot,
                childResult.get().maxDeltaIndex, ownedHiddenStateNames));
    }

    /**
     * Builds the delta sub-plan: a signed aggregate over the base table's changes.
     *
     * <p>Input shape (from normalize):
     * <pre>
     *   Aggregate(normalized) → child subtree (with dml_factor injected)
     * </pre>
     *
     * <p>Output shape:
     * <pre>
     *   Project(row_id, group_keys, coalesced delta outputs...)
     *     └── Aggregate(delta: SUM(signed_expr), SUM(case_when_not_null), ...)
     *           └── child subtree with dml_factor
     * </pre>
     *
     * <p>The delta aggregate replaces each original agg function with signed delta expressions:
     * <ul>
     *   <li>COUNT(*): delta = SUM(dml_factor)</li>
     *   <li>COUNT(expr): delta = SUM(IF(expr IS NULL, 0, dml_factor))</li>
     *   <li>SUM(expr): delta_sum = SUM(IF(dml_factor > 0, expr, -expr)),
     *                  delta_count = SUM(IF(expr IS NULL, 0, dml_factor))</li>
     *   <li>AVG(expr): same as SUM (visible value derived later from hidden sum/count)</li>
     * </ul>
     *
     * <p>A top project wraps the aggregate to:
     * 1. Compute row_id (hash of group keys for grouped, 0 for scalar).
     * 2. Apply COALESCE to NULL-susceptible outputs (SUM may return NULL for all-NULL groups).
     */
    DeltaPlanParts buildDeltaSubPlan(LogicalAggregate<?> normalizedAgg,
            IvmDeltaRewriteResult childResult, IvmAggMeta aggMeta) {
        Plan newAggChild = childResult.plan;
        Slot dmlFactorSlot = childResult.dmlFactorSlot;

        List<NamedExpression> deltaAggOutputs = new ArrayList<>();
        int groupKeySize = aggMeta.getGroupKeySlots().size();
        for (Expression groupByExpr : normalizedAgg.getGroupByExpressions()) {
            if (!(groupByExpr instanceof NamedExpression)) {
                throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                        "IVM agg delta rewrite requires slot-like group key, but got: "
                        + groupByExpr);
            }
            deltaAggOutputs.add((NamedExpression) groupByExpr);
        }

        Alias deltaGroupCount = new Alias(new Sum(dmlFactorSlot), Column.IVM_DELTA_GROUP_COUNT_COL);
        deltaAggOutputs.add(deltaGroupCount);

        // Dispatch each normalized aggregate target to its processor. The processor appends only the delta outputs
        // needed by that aggregate function, such as signed SUM, non-NULL COUNT, or MIN/MAX insert/delete extrema.
        // When multiple targets share the same hidden state column (visible or hidden), only one delta
        // aggregate output is emitted per column name.
        Set<String> emittedDeltaNames = new HashSet<>();
        for (IvmAggTarget target : aggMeta.getAggTargets()) {
            aggFunctionRegistry.appendDeltaAggregateOutputs(
                    target, dmlFactorSlot, deltaAggOutputs, aggExpressionBuilder, emittedDeltaNames);
        }

        LogicalAggregate<?> deltaAgg = withDeltaAggregateOutput(normalizedAgg, deltaAggOutputs, newAggChild);
        List<NamedExpression> topOutputs = new ArrayList<>();
        Alias rowIdAlias = new Alias(
                IvmUtil.buildRowIdHash(deltaAgg.getOutput().subList(0, groupKeySize)), Column.IVM_ROW_ID_COL);
        topOutputs.add(rowIdAlias);

        // Processors that pack every change row into one aggregate column (ARRAY_AGG packs
        // (dml_factor, elem) into a struct array) derive their polarity columns here, above the
        // aggregate: an aggregate output cannot reference a sibling aggregate output, but a column
        // of the top delta project can. Derived outputs keep the same transient names the apply
        // stage resolves below.
        Map<String, Slot> deltaAggOutputByName = indexSlotsByName(deltaAgg.getOutput());
        for (IvmAggTarget target : aggMeta.getAggTargets()) {
            aggFunctionRegistry.appendDeltaTopProjectOutputs(
                    target, deltaAggOutputByName, topOutputs, aggExpressionBuilder);
        }

        Set<String> zeroDefaultDeltaOutputNames = collectZeroDefaultDeltaOutputNames(aggMeta);
        List<Slot> deltaAggOutputSlots = deltaAgg.getOutput();
        for (int i = 0; i < deltaAggOutputSlots.size(); i++) {
            Slot slot = deltaAggOutputSlots.get(i);
            if (i >= groupKeySize && zeroDefaultDeltaOutputNames.contains(slot.getName())) {
                topOutputs.add(new Alias(new Coalesce(slot, aggExpressionBuilder.zeroOf(slot.getDataType())),
                        slot.getName()));
            } else {
                topOutputs.add(slot);
            }
        }

        LogicalProject<?> topDeltaProject = new LogicalProject<>(ImmutableList.copyOf(topOutputs), deltaAgg);
        Map<String, Slot> outputByName = indexSlotsByName(topDeltaProject.getOutput());
        Slot deltaGroupCountSlot = outputByName.get(Column.IVM_DELTA_GROUP_COUNT_COL);
        Map<IvmAggDeltaSlotRef, Slot> applyDeltaSlots = new LinkedHashMap<>();
        for (IvmAggTarget target : aggMeta.getAggTargets()) {
            // Convert generated delta output names into stable logical keys before the apply project starts building
            // expressions. Apply expressions should depend on target ordinal + logical slot kind, not string names.
            aggFunctionRegistry.mapApplyDeltaSlots(
                    target, outputByName, applyDeltaSlots, deltaGroupCountSlot, aggExpressionBuilder);
        }
        // Group keys are resolved by slot identity, not by name: same-named keys (e.g.
        // l.id / r.id after a join) collapse to the last matching slot under a name index.
        List<Slot> deltaOutputSlots = topDeltaProject.getOutput();
        Map<ExprId, Slot> deltaOutputsByExprId = new HashMap<>(deltaOutputSlots.size());
        for (Slot slot : deltaOutputSlots) {
            deltaOutputsByExprId.putIfAbsent(slot.getExprId(), slot);
        }
        List<Slot> deltaGroupKeySlots = new ArrayList<>(groupKeySize);
        Map<ExprId, Slot> deltaGroupKeySlotsByExprId = new HashMap<>(groupKeySize);
        for (Slot groupKey : aggMeta.getGroupKeySlots()) {
            Slot resolved = deltaOutputsByExprId.get(groupKey.getExprId());
            if (resolved == null) {
                throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                        "IVM agg delta rewrite failed to resolve delta group key slot: "
                        + groupKey);
            }
            deltaGroupKeySlots.add(resolved);
            deltaGroupKeySlotsByExprId.putIfAbsent(resolved.getExprId(), resolved);
        }
        // Name-keyed view, kept only for lookups on distinct key names (see field comment).
        Map<String, Slot> groupKeySlotsByName = new LinkedHashMap<>();
        for (Slot resolved : deltaGroupKeySlots) {
            groupKeySlotsByName.put(resolved.getName(), resolved);
        }

        return new DeltaPlanParts(topDeltaProject, outputByName.get(Column.IVM_ROW_ID_COL),
                deltaGroupCountSlot, applyDeltaSlots, deltaGroupKeySlots,
                deltaGroupKeySlotsByExprId, groupKeySlotsByName);
    }

    /**
     * Builds the apply plan: merges delta into MV current state.
     *
     * <p>Plan shape:
     * <pre>
     *   Project(normalized aggregate outputs + __DORIS_IVM_DML_FACTOR_COL__)
     *     └── Filter(net-zero)            // grouped agg only
     *         └── RightOuterJoin(mv.row_id = delta.row_id)
     *             ├── MV current-state scan (with delete-sign filter)  [large, probe side]
     *             └── delta sub-plan                                   [small, build side]
     * </pre>
     *
     * <p>For each normalized aggregate output, computes:
     * <ul>
     *   <li>group keys: from delta side</li>
     *   <li>hidden state: COALESCE(mv_old, 0) + delta (with assert_true for non-negative counts)</li>
     *   <li>visible value: derived from new hidden state via per-function processors</li>
     * </ul>
     *
     * <p>Dml factor represents final row action rather than input delta polarity:
     * grouped agg deletes the MV row only when {@code new_group_count <= 0}; scalar agg always upserts.
     *
     * <p>Net-zero filter (grouped only): NOT(mv.row_id IS NULL AND delta_group_count <= 0)
     * prevents inserting delete-sign rows for groups that never existed in the MV.
     */
    LogicalProject<?> buildApplyPlan(LogicalAggregate<?> normalizedAgg,
            DeltaPlanParts delta, IvmAggMeta aggMeta, IvmIncrRefreshContext ctx,
            IvmDeltaRewriteState rewriteState, int maxDeltaIndex) {
        LogicalOlapScan rawMvScan = buildMvScan(ctx.getMtmv(), ctx);
        boolean isDryRun = ctx.getConnectContext() != null
                && ctx.getConnectContext().getStatementContext() != null
                && ctx.getConnectContext().getStatementContext().getIvmRewriteContext()
                        .map(IvmRewriteContext::isDryRun)
                        .orElse(false);
        if (!aggMeta.isScalarAgg() && !rewriteState.hasDuplicateBaseTable()
                && rewriteState.hasVerifiedMvPartitionKey() && !isDryRun) {
            if (Config.isNotCloudMode()) {
                rawMvScan = pruneMvScanPartitions(rawMvScan, delta.topDeltaProject, ctx.getMtmv(),
                        rewriteState.cteProducersById());
            } else if (ctx.getRewriteResult() != null) {
                // In cloud mode, defer MV partition pruning until CloudTableStreamReadStateHook
                // has pinned the authoritative Meta Service read snapshot on all stream scans.
                ctx.getRewriteResult().setCanPruneApplyMvPartitions(true);
            }
        }
        LogicalPlan mvPlan = BindRelation.checkAndAddDeleteSignFilter(
                rawMvScan, ctx.getConnectContext(), ctx.getMtmv());
        IvmDeltaRewriteHelper.SlotNameIndex rawMvOutputByName = helper.indexOutputsByName(rawMvScan.getOutput());
        Slot mvRowId = rawMvOutputByName.getOrThrow(Column.IVM_ROW_ID_COL);
        // MV (large) on left as probe side, delta (small) on right as build side.
        // With ivm_use_full_keys, the join also matches on identity key columns (null-safe equality) so that
        // a row_id hash collision between distinct groups cannot conflate MV rows with delta rows.
        LogicalJoin<Plan, Plan> join = new LogicalJoin<>(JoinType.RIGHT_OUTER_JOIN,
                buildApplyJoinConjuncts(ctx, rawMvOutputByName, mvRowId, delta, normalizedAgg, aggMeta, rewriteState),
                mvPlan, delta.topDeltaProject, JoinReorderContext.EMPTY);
        // The MV-side group count distinguishes "delta row matched no MV row" from "matched a
        // group whose row-id is NULL" (single-key row-ids may be NULL); COUNT(*) is never NULL
        // for a stored group, so a NULL mv group count means the delta row is unmatched.
        Slot mvGroupCount = rawMvOutputByName.getOrThrow(aggMeta.getGroupCountSlot().getName());
        Plan joinInput = aggMeta.isScalarAgg() ? join : buildNetZeroFilter(join, delta, mvGroupCount);

        Map<String, Expression> finalByColumnName = new LinkedHashMap<>();
        Map<ExprId, Expression> finalByExprId = new HashMap<>();
        Expression newGroupCount = aggExpressionBuilder.assertNonNegative(
                new Add(aggExpressionBuilder.zeroIfNullMvSlot(
                        rawMvOutputByName, aggMeta.getGroupCountSlot().getName()),
                        deltaGroupCount(delta)),
                "negative group count");
        finalByColumnName.put(Column.IVM_ROW_ID_COL, delta.rowIdSlot);
        finalByColumnName.put(aggMeta.getGroupCountSlot().getName(), newGroupCount);
        // Group keys are emitted from the delta side below, resolved by slot identity, and
        // must not enter the name-keyed map: same-named keys would overwrite each other.

        Set<String> visibleColumnNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (IvmAggTarget target : aggMeta.getAggTargets()) {
            visibleColumnNames.add(target.getVisibleSlot().getName());
            if (!IvmUtil.isIvmHiddenColumn(target.getValueStateColumnName())) {
                visibleColumnNames.add(target.getValueStateColumnName());
            }
        }
        IvmAggApplyContext applyContext = new IvmAggApplyContext(
                finalByColumnName, finalByExprId, rawMvOutputByName, delta.applyDeltaSlots, newGroupCount,
                aggExpressionBuilder, visibleColumnNames);
        for (IvmAggTarget target : aggMeta.getAggTargets()) {
            // The same processor that declared the target's delta outputs now merges old MV state and resolved delta
            // slots into the final visible column and any hidden state columns.
            aggFunctionRegistry.appendApplyExpressions(target, applyContext);
        }

        Expression dmlFactor = aggMeta.isScalarAgg()
                ? new TinyIntLiteral((byte) 1)
                : new If(new LessThanEqual(newGroupCount, new BigIntLiteral(0)),
                        new TinyIntLiteral((byte) -1), new TinyIntLiteral((byte) 1));

        List<NamedExpression> finalOutputs = new ArrayList<>();
        Set<String> emittedColumnNames = new HashSet<>();
        // Keep the normalized aggregate schema here. The normalize-added top project computes row-id above this
        // project, and the final sink project reorders columns by MV schema.
        for (Slot target : normalizedAgg.getOutput()) {
            if (aggMeta.getInternalAggOutputNames().contains(target.getName())) {
                // Computed only to derive another state column; it is not part of the MV row.
                continue;
            }
            emittedColumnNames.add(target.getName());
            // A group key output takes the delta-side key slot: a group that is new in the
            // delta has no MV row to copy from. Same-named keys are disambiguated by slot
            // identity against aggMeta's ordered group keys.
            int groupKeyIndex = groupKeyIndexIn(target, aggMeta);
            Expression expr = groupKeyIndex >= 0
                    ? delta.deltaGroupKeySlots.get(groupKeyIndex)
                    : finalByExprId.getOrDefault(target.getExprId(), finalByColumnName.get(target.getName()));
            if (expr == null) {
                throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                        "IVM agg delta rewrite missing output expression for column: "
                        + target.getName());
            }
            finalOutputs.add(new Alias(target.getExprId(), expr, target.getName()));
        }
        // Hidden states the aggregate does not output itself (a derived state such as MIN/MAX's bound
        // column, computed by the project above the aggregate) still have to reach the MV row. They
        // are already in the expression map; append the ones the aggregate schema did not cover,
        // keeping the normalized slot's expr id so the sink still binds to this output.
        for (IvmAggTarget aggTarget : aggMeta.getAggTargets()) {
            for (Slot hiddenSlot : aggTarget.getHiddenStateSlots().values()) {
                String name = hiddenSlot.getName();
                if (emittedColumnNames.contains(name) || !IvmUtil.isIvmHiddenColumn(name)) {
                    continue;
                }
                Expression expr = finalByColumnName.get(name);
                if (expr == null) {
                    throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                            "IVM agg delta rewrite missing state expression for column: " + name);
                }
                emittedColumnNames.add(name);
                finalOutputs.add(new Alias(hiddenSlot.getExprId(), expr, name));
            }
        }
        finalOutputs.add(new Alias(dmlFactor, Column.IVM_DML_FACTOR_COL));
        finalOutputs.add(new Alias(rewriteState.toSequence(maxDeltaIndex), Column.SEQUENCE_COL));
        return new LogicalProject<>(ImmutableList.copyOf(finalOutputs), joinInput);
    }

    private ImmutableList<Expression> buildApplyJoinConjuncts(IvmIncrRefreshContext ctx,
            IvmDeltaRewriteHelper.SlotNameIndex rawMvOutputByName, Slot mvRowId, DeltaPlanParts delta,
            LogicalAggregate<?> normalizedAgg, IvmAggMeta aggMeta, IvmDeltaRewriteState rewriteState) {
        ImmutableList.Builder<Expression> conjuncts = ImmutableList.builder();
        Set<ExprId> addedMvSlots = new HashSet<>();
        IvmRewriteResult rewriteResult = ctx.getRewriteResult();
        boolean enableInsertStrict = ctx.getConnectContext() == null
                || ctx.getConnectContext().getSessionVariable() == null
                || ctx.getConnectContext().getSessionVariable().getEnableInsertStrict();
        List<Slot> identityKeys = rewriteResult == null ? null : rewriteResult.getIdentityKeySlots();
        if (identityKeys != null) {
            for (Slot identityKey : identityKeys) {
                // The MV side is matched by column name (the MV key columns are the
                // normalized outputs). When an MV selects same-named group keys under
                // output aliases, the alias differs from the key slot name and this lookup
                // misses: the identity conjunct is skipped and the row-id conjunct still
                // guards the join, so no wrong value is produced. The delta side below is
                // always resolved by slot identity (findDeltaGroupKeyByExprId), so a matched
                // identity key can never be paired with the wrong delta slot.
                Slot mvKey = rawMvOutputByName.get(identityKey.getName());
                if (mvKey == null) {
                    continue;
                }
                Slot directDeltaKey = findDeltaGroupKeyByExprId(delta, identityKey);
                Slot deltaKey = directDeltaKey != null
                        ? directDeltaKey
                        : findDeltaKeyByLineageOrName(delta, identityKey, rewriteResult, mvKey, enableInsertStrict);
                if (deltaKey == null) {
                    continue;
                }
                addedMvSlots.add(mvKey.getExprId());
                conjuncts.add(new NullSafeEqual(mvKey, deltaKey));
            }
        }
        // When an aggregate MV defines explicit KEY, PARTITION BY, or HASH distribution columns,
        // those visible columns precede __DORIS_IVM_ROW_ID_COL__ in the physical schema. Adding
        // redundant equality conjuncts on any visible key column that directly passes through a
        // group key unlocks Bucket Shuffle Join (and runtime-filter / prefix pruning when both
        // sides are non-nullable and use EqualTo) even without ivm_use_full_keys.
        Set<String> visibleMvKeyNames = collectVisibleMvKeyColumnNames(ctx.getMtmv());
        if (!visibleMvKeyNames.isEmpty()) {
            Map<String, Integer> directGroupKeyByMvColName = resolveDirectGroupKeyMapping(
                    rewriteState.normalizedRootPlan(), normalizedAgg, aggMeta, visibleMvKeyNames);
            for (String keyColName : visibleMvKeyNames) {
                Integer groupKeyIndex = directGroupKeyByMvColName.get(keyColName);
                if (groupKeyIndex == null) {
                    continue;
                }
                Slot mvKey = rawMvOutputByName.get(keyColName);
                Slot deltaKey = delta.deltaGroupKeySlots.get(groupKeyIndex);
                if (mvKey == null
                        || !isApplyKeyTypeCompatible(mvKey.getDataType(), deltaKey.getDataType(), enableInsertStrict)
                        || !addedMvSlots.add(mvKey.getExprId())) {
                    continue;
                }
                conjuncts.add(!mvKey.nullable() && !deltaKey.nullable()
                        ? new EqualTo(mvKey, deltaKey)
                        : new NullSafeEqual(mvKey, deltaKey));
            }
        }
        // Row-id may be NULL (single key used directly as largeint), so match with null-safe
        // equality: a NULL row-id matches the MV row of the NULL-key group.
        if (addedMvSlots.add(mvRowId.getExprId())) {
            conjuncts.add(new NullSafeEqual(mvRowId, delta.rowIdSlot));
        }
        return conjuncts.build();
    }

    private boolean isApplyKeyTypeCompatible(DataType mvType, DataType deltaType, boolean enableInsertStrict) {
        // Skip CHAR: storage CHAR decoding truncates at embedded NUL bytes (strnlen), which can
        // differ from a computed CHAR value in the delta and miss an existing MV group.
        if (mvType.isCharType() || deltaType.isCharType()) {
            return false;
        }
        // Under enable_insert_strict=false, non-strict writes can silently truncate an overlong
        // computed VARCHAR key to the MV column's length while the delta keeps the untruncated
        // value, so adding a VARCHAR key conjunct could miss an existing MV group.
        if (!enableInsertStrict && (mvType.isVarcharType() || deltaType.isVarcharType())) {
            return false;
        }
        if (mvType.equals(deltaType)) {
            return true;
        }
        // MV creation may widen a forwarded VARCHAR column (e.g. under
        // use_max_length_of_varchar_in_ctas); widening preserves value equality and hash routing.
        if (mvType instanceof VarcharType && deltaType instanceof VarcharType) {
            int mvLen = ((VarcharType) mvType).getLen();
            int deltaLen = ((VarcharType) deltaType).getLen();
            return mvLen < 0 || (deltaLen >= 0 && mvLen >= deltaLen);
        }
        return false;
    }

    private Set<String> collectVisibleMvKeyColumnNames(MTMV mtmv) {
        Set<String> keyNames = new LinkedHashSet<>();
        for (Column col : mtmv.getKeyColumnsByIndexId(mtmv.getBaseIndexId())) {
            if (col.isVisible() && !IvmUtil.isIvmHiddenColumn(col.getName())) {
                keyNames.add(col.getName());
            }
        }
        for (Column col : mtmv.getPartitionColumns()) {
            if (col.isVisible() && !IvmUtil.isIvmHiddenColumn(col.getName())) {
                keyNames.add(col.getName());
            }
        }
        DistributionInfo distributionInfo = mtmv.getDefaultDistributionInfo();
        if (distributionInfo instanceof HashDistributionInfo) {
            for (Column col : ((HashDistributionInfo) distributionInfo).getDistributionColumns()) {
                if (col.isVisible() && !IvmUtil.isIvmHiddenColumn(col.getName())) {
                    keyNames.add(col.getName());
                }
            }
        }
        return keyNames;
    }

    /**
     * Maps each requested visible MV output column name to its group-key index when the column is
     * a direct passthrough (or plain rename) of a group key slot of {@code normalizedAgg}. Columns
     * that apply any expression or cast above the aggregate are omitted so we never pair a
     * transformed MV value against an untransformed delta group key. Matching uses
     * {@link String#equalsIgnoreCase(String)} to align with Doris catalog column lookup and avoid
     * Unicode {@code toLowerCase} length-changing collisions.
     */
    private Map<String, Integer> resolveDirectGroupKeyMapping(Plan rootPlan,
            LogicalAggregate<?> normalizedAgg, IvmAggMeta aggMeta, Set<String> targetColNames) {
        if (rootPlan == null || aggMeta.isScalarAgg() || targetColNames.isEmpty()) {
            return Collections.emptyMap();
        }
        List<LogicalProject<?>> projectsAboveAgg = new ArrayList<>();
        Plan current = rootPlan;
        while (current != normalizedAgg) {
            if (current instanceof LogicalProject) {
                projectsAboveAgg.add((LogicalProject<?>) current);
                current = current.child(0);
            } else if (current instanceof LogicalSubQueryAlias || current instanceof LogicalFilter) {
                current = current.child(0);
            } else {
                return Collections.emptyMap();
            }
        }
        Map<String, Integer> result = new HashMap<>();
        List<Slot> rootOutputs = rootPlan.getOutput();
        for (String targetColName : targetColNames) {
            if (IvmUtil.isIvmHiddenColumn(targetColName)) {
                continue;
            }
            Slot matchedRootSlot = null;
            boolean ambiguous = false;
            for (Slot rootSlot : rootOutputs) {
                if (rootSlot.getName().equalsIgnoreCase(targetColName)) {
                    if (matchedRootSlot != null) {
                        ambiguous = true;
                        break;
                    }
                    matchedRootSlot = rootSlot;
                }
            }
            if (ambiguous || matchedRootSlot == null) {
                continue;
            }
            Slot traced = traceDirectSlotThroughProjects(matchedRootSlot, projectsAboveAgg);
            if (traced == null) {
                continue;
            }
            int groupKeyIndex = groupKeyIndexIn(traced, aggMeta);
            if (groupKeyIndex >= 0) {
                result.put(targetColName, groupKeyIndex);
            }
        }
        return result;
    }

    private Slot traceDirectSlotThroughProjects(Slot rootSlot, List<LogicalProject<?>> projectsAboveAgg) {
        Slot current = rootSlot;
        for (LogicalProject<?> project : projectsAboveAgg) {
            NamedExpression defining = null;
            for (NamedExpression expr : project.getProjects()) {
                if (expr.getExprId().equals(current.getExprId())) {
                    defining = expr;
                    break;
                }
            }
            if (defining == null) {
                return null;
            }
            if (defining instanceof Slot) {
                current = (Slot) defining;
            } else if (defining instanceof Alias && defining.child(0) instanceof Slot) {
                current = (Slot) defining.child(0);
            } else {
                return null;
            }
        }
        return current;
    }

    /**
     * Resolves the delta-side key slot when an identity key does not directly share an ExprId with
     * a delta group key:
     * <ul>
     *   <li>Hidden key carriers and exact-name sink-adapter re-aliases follow lineage
     *       unconditionally (preserving merge-base behavior for bare keys).</li>
     *   <li>Case-only re-aliases follow lineage only when the MV column preserves the delta key's
     *       value representation ({@link #isApplyKeyTypeCompatible}), avoiding lossy predicates
     *       such as STRING stored as VARCHAR(65533).</li>
     *   <li>Renamed projected aliases return null so they neither emit new lossy predicates nor
     *       cross-bind by name to a different group key.</li>
     *   <li>Legacy callers without lineage metadata fall back to name-based lookup.</li>
     * </ul>
     */
    private Slot findDeltaKeyByLineageOrName(DeltaPlanParts delta, Slot identityKey,
            IvmRewriteResult rewriteResult, Slot mvKey, boolean enableInsertStrict) {
        Slot originKey = rewriteResult == null ? null : rewriteResult.getIdentityKeySource(identityKey.getExprId());
        if (originKey != null) {
            boolean isHiddenKey = identityKey.getName().startsWith(Column.IVM_KEY_COL_PREFIX);
            if (isHiddenKey || identityKey.getName().equals(originKey.getName())) {
                return findDeltaGroupKeyByExprId(delta, originKey);
            }
            if (String.CASE_INSENSITIVE_ORDER.compare(identityKey.getName(), originKey.getName()) == 0) {
                Slot resolved = findDeltaGroupKeyByExprId(delta, originKey);
                return resolved != null
                        && isApplyKeyTypeCompatible(mvKey.getDataType(), resolved.getDataType(), enableInsertStrict)
                        ? resolved : null;
            }
            return null;
        }
        if (rewriteResult != null) {
            ExprId originExprId = rewriteResult.resolveIdentityKeyOrigin(identityKey.getExprId());
            if (!originExprId.equals(identityKey.getExprId())) {
                Slot resolved = delta.deltaGroupKeySlotsByExprId.get(originExprId);
                if (resolved != null) {
                    return resolved;
                }
            }
        }
        return findDeltaKeyByName(delta, identityKey.getName());
    }

    private Slot findDeltaGroupKeyByExprId(DeltaPlanParts delta, Slot target) {
        return delta.deltaGroupKeySlotsByExprId.get(target.getExprId());
    }

    private Slot findDeltaKeyByName(DeltaPlanParts delta, String name) {
        Slot direct = null;
        for (Slot keySlot : delta.deltaGroupKeySlots) {
            if (keySlot.getName().equals(name)) {
                if (direct != null) {
                    throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                            "IVM ambiguous identity key match for key name: " + name);
                }
                direct = keySlot;
            }
        }
        if (direct != null) {
            return direct;
        }
        String embedded = parseHiddenKeyOriginalName(name);
        if (embedded == null) {
            return null;
        }
        // The embedded name was sanitized at the sink (IVM/Doris prefixes and _COL__ stripped,
        // possibly truncated), so the delta group keys must be sanitized the same way to match.
        // Prefer an exact sanitized match before considering a unique case-insensitive match so
        // distinct keys such as l.id and r.ID stay unambiguous.
        Slot exactMatched = null;
        Slot foldedMatched = null;
        boolean foldedAmbiguous = false;
        for (Slot keySlot : delta.deltaGroupKeySlots) {
            String sanitized = IvmUtil.sanitizeIvmKeyName(keySlot.getName());
            if (sanitized.equals(embedded)) {
                if (exactMatched != null) {
                    throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                            "IVM ambiguous identity key match for embedded key name: " + embedded);
                }
                exactMatched = keySlot;
            } else if (sanitized.equalsIgnoreCase(embedded)) {
                if (foldedMatched != null) {
                    foldedAmbiguous = true;
                } else {
                    foldedMatched = keySlot;
                }
            }
        }
        if (exactMatched != null) {
            return exactMatched;
        }
        if (foldedAmbiguous) {
            throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                    "IVM ambiguous identity key match for embedded key name: " + embedded);
        }
        return foldedMatched;
    }

    private String parseHiddenKeyOriginalName(String hiddenName) {
        if (hiddenName == null || !hiddenName.startsWith(Column.IVM_KEY_COL_PREFIX)) {
            return null;
        }
        String body = hiddenName.substring(Column.IVM_KEY_COL_PREFIX.length());
        int firstUnderscore = body.indexOf('_');
        if (firstUnderscore <= 0 || !body.endsWith("_COL__")) {
            return null;
        }
        String rest = body.substring(firstUnderscore + 1);
        return rest.substring(0, rest.length() - "_COL__".length());
    }

    private LogicalFilter<Plan> buildNetZeroFilter(LogicalJoin<Plan, Plan> join, DeltaPlanParts delta,
            Slot mvGroupCount) {
        // Drop delta rows that match no MV row and have no net effect (count <= 0). The MV-side
        // group count is used instead of the row-id because a NULL row-id no longer implies an
        // unmatched delta row: with a single key used directly as the row-id, the NULL-key group
        // also has a NULL row-id, but its stored COUNT(*) is still non-NULL.
        Expression filter = new Not(new And(new IsNull(mvGroupCount),
                new LessThanEqual(deltaGroupCount(delta), new BigIntLiteral(0))));
        return new LogicalFilter<>(ImmutableSet.of(filter), join);
    }

    private LogicalAggregate<?> withDeltaAggregateOutput(LogicalAggregate<?> normalizedAgg,
            List<NamedExpression> deltaAggOutputs, Plan newAggChild) {
        LogicalAggregate<?> newAgg = normalizedAgg.withAggOutputChild(deltaAggOutputs, newAggChild);
        if (!normalizedAgg.getSourceRepeat().isPresent()) {
            return newAgg;
        }
        Optional<LogicalRepeat<?>> sourceRepeat = newAggChild.collectFirst(LogicalRepeat.class::isInstance);
        if (!sourceRepeat.isPresent()) {
            throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                    "IVM agg delta rewrite failed to resolve rewritten source repeat");
        }
        return newAgg.withSourceRepeat(sourceRepeat.get());
    }

    private LogicalOlapScan buildMvScan(MTMV mtmv, IvmIncrRefreshContext ctx) {
        return new LogicalOlapScan(
                ctx.getConnectContext().getStatementContext().getNextRelationId(),
                mtmv,
                ImmutableList.of(mtmv.getQualifiedDbName()),
                ImmutableList.of(),
                mtmv.getPartitionIds(),
                mtmv.getBaseIndexId(),
                PreAggStatus.unset(),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.empty(),
                ImmutableList.of());
    }

    /** Looks up the delta_group_count slot from delta plan parts. */
    private Expression deltaGroupCount(DeltaPlanParts delta) {
        return delta.deltaGroupCountSlot;
    }

    /**
     * Collects delta output names where NULL should be normalized to zero before apply.
     *
     * <p>Needed for arithmetic merge operands where NULL means "no delta contribution":
     * <ul>
     *   <li>Scalar aggregate group count can be NULL when base table is empty</li>
     *   <li>SUM-like signed deltas can be NULL when all input expressions are NULL</li>
     * </ul>
     */
    private Set<String> collectZeroDefaultDeltaOutputNames(IvmAggMeta aggMeta) {
        Set<String> outputNames = new LinkedHashSet<>();
        if (aggMeta.isScalarAgg()) {
            outputNames.add(Column.IVM_DELTA_GROUP_COUNT_COL);
        }
        for (IvmAggTarget target : aggMeta.getAggTargets()) {
            aggFunctionRegistry.collectZeroDefaultDeltaOutputNames(
                    target, aggMeta.isScalarAgg(), outputNames, aggExpressionBuilder);
        }
        return outputNames;
    }

    private Map<String, Slot> indexSlotsByName(List<Slot> slots) {
        Map<String, Slot> slotByName = new LinkedHashMap<>();
        for (Slot slot : slots) {
            slotByName.put(slot.getName(), slot);
        }
        return slotByName;
    }

    /** Index of {@code slot} among the aggregate group keys, or -1 when it is not a group key. */
    private int groupKeyIndexIn(Slot slot, IvmAggMeta aggMeta) {
        List<Slot> groupKeys = aggMeta.getGroupKeySlots();
        for (int i = 0; i < groupKeys.size(); i++) {
            if (groupKeys.get(i).getExprId().equals(slot.getExprId())) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Prunes the MV apply scan's selected partitions using the pinned delta stream scans in the
     * rewritten incremental refresh plan. Called from {@code IvmIncrRefreshMTMV} after cloud read
     * states have been installed so that the apply scan's partition restriction is derived from
     * the exact same Meta Service snapshot as the delta scans.
     */
    public static Plan pruneApplyMvPartitions(Plan plan, MTMV mtmv) {
        if (plan == null || mtmv == null || mtmv.getPartitionIds().size() <= 1) {
            return plan;
        }
        Map<CTEId, LogicalCTEProducer<?>> cteProducersById = collectCteProducersById(plan);
        return rewriteApplyJoinMvScan(plan, mtmv, cteProducersById);
    }

    private static Map<CTEId, LogicalCTEProducer<?>> collectCteProducersById(Plan plan) {
        Map<CTEId, LogicalCTEProducer<?>> producers = new HashMap<>();
        plan.foreach(node -> {
            if (node instanceof LogicalCTEProducer) {
                LogicalCTEProducer<?> producer = (LogicalCTEProducer<?>) node;
                producers.put(producer.getCteId(), producer);
            }
        });
        return producers;
    }

    private static Plan rewriteApplyJoinMvScan(Plan plan, MTMV mtmv,
            Map<CTEId, LogicalCTEProducer<?>> cteProducersById) {
        if (plan instanceof LogicalJoin) {
            LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) plan;
            if (join.getJoinType() == JoinType.RIGHT_OUTER_JOIN
                    && containsMvScan(join.left(), mtmv.getId())) {
                Optional<List<Long>> affected = resolveAffectedMvPartitionIdsFromDelta(
                        join.right(), mtmv, cteProducersById);
                if (!affected.isPresent()) {
                    return plan;
                }
                Plan prunedLeft = replaceMvScanPartitions(join.left(), mtmv.getId(), affected.get());
                return join.withChildren(ImmutableList.of(prunedLeft, join.right()));
            }
        }
        List<Plan> children = plan.children();
        if (children.isEmpty()) {
            return plan;
        }
        boolean changed = false;
        List<Plan> newChildren = new ArrayList<>(children.size());
        for (Plan child : children) {
            Plan rewritten = rewriteApplyJoinMvScan(child, mtmv, cteProducersById);
            if (rewritten != child) {
                changed = true;
            }
            newChildren.add(rewritten);
        }
        return changed ? plan.withChildren(newChildren) : plan;
    }

    private static boolean containsMvScan(Plan plan, long mtmvId) {
        if (plan instanceof LogicalOlapScan && !(plan instanceof LogicalOlapTableStreamScan)) {
            return ((LogicalOlapScan) plan).getTable().getId() == mtmvId;
        }
        for (Plan child : plan.children()) {
            if (containsMvScan(child, mtmvId)) {
                return true;
            }
        }
        return false;
    }

    private static Plan replaceMvScanPartitions(Plan plan, long mtmvId, List<Long> affectedMvPartitionIds) {
        if (plan instanceof LogicalOlapScan && !(plan instanceof LogicalOlapTableStreamScan)) {
            LogicalOlapScan scan = (LogicalOlapScan) plan;
            if (scan.getTable().getId() == mtmvId) {
                return scan.withSelectedPartitionIds(affectedMvPartitionIds);
            }
            return plan;
        }
        List<Plan> children = plan.children();
        if (children.isEmpty()) {
            return plan;
        }
        boolean changed = false;
        List<Plan> newChildren = new ArrayList<>(children.size());
        for (Plan child : children) {
            Plan rewritten = replaceMvScanPartitions(child, mtmvId, affectedMvPartitionIds);
            if (rewritten != child) {
                changed = true;
            }
            newChildren.add(rewritten);
        }
        return changed ? plan.withChildren(newChildren) : plan;
    }

    private static LogicalOlapScan pruneMvScanPartitions(LogicalOlapScan rawMvScan, Plan deltaPlan, MTMV mtmv,
            Map<CTEId, LogicalCTEProducer<?>> cteProducersById) {
        Optional<List<Long>> affected = resolveAffectedMvPartitionIdsFromDelta(deltaPlan, mtmv, cteProducersById);
        return affected.map(rawMvScan::withSelectedPartitionIds).orElse(rawMvScan);
    }

    private static Optional<List<Long>> resolveAffectedMvPartitionIdsFromDelta(Plan deltaPlan, MTMV mtmv,
            Map<CTEId, LogicalCTEProducer<?>> cteProducersById) {
        Optional<Map<OlapTable, Set<Long>>> deltaPartitionsByTable =
                collectDeltaPartitionsFromPlan(deltaPlan, cteProducersById);
        if (!deltaPartitionsByTable.isPresent()) {
            return Optional.empty();
        }
        return MTMVPartitionUtil.resolveAffectedMvPartitionIds(mtmv, deltaPartitionsByTable.get());
    }

    /**
     * Verifies that the MV's effective partition output slot in {@code plan} traces directly
     * (without expressions or column swaps from an explicit MV column list) to a recorded PCT
     * base table partition column in {@code mtmv.getMvPartitionInfo().getPctInfos()}.
     */
    static boolean hasVerifiedMvPartitionKey(Plan plan, MTMV mtmv) {
        if (plan == null || mtmv == null) {
            return false;
        }
        MTMVPartitionInfo mvPartitionInfo = mtmv.getMvPartitionInfo();
        if (mvPartitionInfo == null
                || mvPartitionInfo.getPartitionType() != MTMVPartitionType.FOLLOW_BASE_TABLE
                || mvPartitionInfo.getPartitionCol() == null
                || mvPartitionInfo.getPartitionCol().isEmpty()
                || CollectionUtils.isEmpty(mvPartitionInfo.getPctInfos())) {
            return false;
        }
        String partitionCol = mvPartitionInfo.getPartitionCol();
        Slot partitionSlot = null;
        for (Slot slot : plan.getOutput()) {
            if (partitionCol.equalsIgnoreCase(slot.getName())) {
                if (partitionSlot != null) {
                    return false;
                }
                partitionSlot = slot;
            }
        }
        if (partitionSlot == null) {
            return false;
        }
        return plan.accept(new PctPartitionColumnTracer(mvPartitionInfo.getPctInfos()), partitionSlot.getExprId());
    }

    private static final class PctPartitionColumnTracer extends PlanVisitor<Boolean, ExprId> {
        private final List<BaseColInfo> pctInfos;

        private PctPartitionColumnTracer(List<BaseColInfo> pctInfos) {
            this.pctInfos = pctInfos;
        }

        @Override
        public Boolean visit(Plan plan, ExprId targetExprId) {
            return false;
        }

        @Override
        public Boolean visitLogicalOlapTableStreamScan(LogicalOlapTableStreamScan scan, ExprId targetExprId) {
            return false;
        }

        @Override
        public Boolean visitLogicalOlapScan(LogicalOlapScan scan, ExprId targetExprId) {
            if (!(scan.getTable() instanceof OlapTable)) {
                return false;
            }
            Slot slot = findSlotByExprId(scan.getOutput(), targetExprId);
            if (slot == null) {
                return false;
            }
            BaseTableInfo tableInfo = new BaseTableInfo((OlapTable) scan.getTable());
            String colName = slot instanceof SlotReference && ((SlotReference) slot).getOriginalColumn().isPresent()
                    ? ((SlotReference) slot).getOriginalColumn().get().getName()
                    : slot.getName();
            for (BaseColInfo pctInfo : pctInfos) {
                if (tableInfo.equals(pctInfo.getTableInfo()) && colName.equalsIgnoreCase(pctInfo.getColName())) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public Boolean visitLogicalProject(LogicalProject<? extends Plan> project, ExprId targetExprId) {
            ExprId nextId = unwrapDirectSlotExprId(findNamedExprByExprId(project.getProjects(), targetExprId));
            return nextId != null && project.child().accept(this, nextId);
        }

        @Override
        public Boolean visitLogicalAggregate(LogicalAggregate<? extends Plan> agg, ExprId targetExprId) {
            ExprId nextId = unwrapDirectSlotExprId(findNamedExprByExprId(agg.getOutputExpressions(), targetExprId));
            if (nextId == null) {
                return false;
            }
            boolean inGroupBy = agg.getGroupByExpressions().stream()
                    .anyMatch(g -> g instanceof Slot && ((Slot) g).getExprId().equals(nextId));
            return inGroupBy && agg.child().accept(this, nextId);
        }

        @Override
        public Boolean visitLogicalFilter(LogicalFilter<? extends Plan> filter, ExprId targetExprId) {
            return filter.child().accept(this, targetExprId);
        }

        @Override
        public Boolean visitLogicalSubQueryAlias(LogicalSubQueryAlias<? extends Plan> alias, ExprId targetExprId) {
            return alias.child().accept(this, targetExprId);
        }

        @Override
        public Boolean visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join, ExprId targetExprId) {
            if (findSlotByExprId(join.left().getOutput(), targetExprId) != null) {
                return join.left().accept(this, targetExprId);
            }
            if (findSlotByExprId(join.right().getOutput(), targetExprId) != null) {
                return join.right().accept(this, targetExprId);
            }
            return false;
        }

        @Override
        public Boolean visitLogicalUnion(LogicalUnion union, ExprId targetExprId) {
            if (!union.getConstantExprsList().isEmpty() || union.children().isEmpty()) {
                return false;
            }
            int idx = -1;
            List<Slot> outputs = union.getOutput();
            for (int i = 0; i < outputs.size(); i++) {
                if (outputs.get(i).getExprId().equals(targetExprId)) {
                    idx = i;
                    break;
                }
            }
            if (idx < 0) {
                return false;
            }
            for (int i = 0; i < union.children().size(); i++) {
                List<SlotReference> childOutputs = union.getRegularChildOutput(i);
                if (idx >= childOutputs.size()
                        || !union.child(i).accept(this, childOutputs.get(idx).getExprId())) {
                    return false;
                }
            }
            return true;
        }
    }

    private static ExprId unwrapDirectSlotExprId(NamedExpression expr) {
        if (expr instanceof Slot) {
            return expr.getExprId();
        }
        if (expr instanceof Alias && ((Alias) expr).child() instanceof Slot) {
            return ((Slot) ((Alias) expr).child()).getExprId();
        }
        return null;
    }

    private static NamedExpression findNamedExprByExprId(List<NamedExpression> exprs, ExprId exprId) {
        for (NamedExpression expr : exprs) {
            if (expr.getExprId().equals(exprId)) {
                return expr;
            }
        }
        return null;
    }

    private static Slot findSlotByExprId(List<Slot> slots, ExprId exprId) {
        for (Slot slot : slots) {
            if (slot.getExprId().equals(exprId)) {
                return slot;
            }
        }
        return null;
    }

    static Map<OlapTable, Set<Long>> collectDeltaPartitionsFromPlan(Plan deltaPlan) {
        return collectDeltaPartitionsFromPlan(deltaPlan, Collections.emptyMap()).orElse(Collections.emptyMap());
    }

    static Optional<Map<OlapTable, Set<Long>>> collectDeltaPartitionsFromPlan(
            Plan deltaPlan, Map<CTEId, LogicalCTEProducer<?>> cteProducersById) {
        Map<OlapTable, Set<Long>> deltaPartitionsByTable = new LinkedHashMap<>();
        Set<CTEId> visitedCtes = new HashSet<>();
        if (!collectDeltaPartitions(deltaPlan, cteProducersById, visitedCtes, deltaPartitionsByTable)) {
            return Optional.empty();
        }
        return Optional.of(deltaPartitionsByTable);
    }

    private static boolean collectDeltaPartitions(Plan node,
            Map<CTEId, LogicalCTEProducer<?>> cteProducersById,
            Set<CTEId> visitedCtes,
            Map<OlapTable, Set<Long>> deltaPartitionsByTable) {
        if (node instanceof LogicalOlapTableStreamScan) {
            LogicalOlapTableStreamScan streamScan = (LogicalOlapTableStreamScan) node;
            if (streamScan.getReadMode() == StreamReadMode.INCREMENTAL) {
                OlapTableStreamWrapper wrapper = streamScan.getTable();
                List<Long> unconsumed = wrapper.filterUnconsumedPartitionIds(streamScan.getSelectedPartitionIds());
                if (!unconsumed.isEmpty()) {
                    deltaPartitionsByTable.computeIfAbsent(wrapper.getBaseTable(), k -> new LinkedHashSet<>())
                            .addAll(unconsumed);
                }
            }
            return true;
        }
        if (node instanceof LogicalCTEConsumer) {
            CTEId cteId = ((LogicalCTEConsumer) node).getCteId();
            if (!visitedCtes.add(cteId)) {
                return true;
            }
            LogicalCTEProducer<?> producer = cteProducersById.get(cteId);
            if (producer == null) {
                return false;
            }
            return collectDeltaPartitions(producer.child(), cteProducersById, visitedCtes, deltaPartitionsByTable);
        }
        for (Plan child : node.children()) {
            if (!collectDeltaPartitions(child, cteProducersById, visitedCtes, deltaPartitionsByTable)) {
                return false;
            }
        }
        return true;
    }

}
