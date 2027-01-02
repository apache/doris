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
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.Partition;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Entry point for IVM delta rewriting.
 *
 * <p>The rewriter visits the normalized tree once and constructs its delta relation recursively. Join children
 * use pre- and post-refresh snapshots as required by their algebraic expansion.
 */
public class IvmDeltaRewriter {

    private final IvmDeltaRewriteHelper helper = IvmDeltaRewriteHelper.INSTANCE;

    /**
     * Prunes the MV apply scan's selected partitions using the pinned delta stream scans in the
     * rewritten incremental refresh plan (called in cloud mode after read states are installed).
     */
    public static Plan pruneApplyMvPartitions(Plan plan, MTMV mtmv) {
        return IvmAggDeltaHandler.pruneApplyMvPartitions(plan, mtmv);
    }

    /**
     * Generates the rewritten sink child for the analyzer rule path.
     * The input sink child may already contain bind-sink adapter projects.
     */
    public Plan generateIncrRefreshPlan(Plan sinkChild, IvmRewriteResult rewriteResult,
            IvmRewriteContext rewriteContext, ConnectContext connectContext) {
        return generateIncrRefreshPlan(sinkChild, rewriteResult, rewriteContext, connectContext,
                Collections.emptyMap());
    }

    /**
     * Generates the rewritten sink child for the analyzer rule path with an optional mapping from
     * MV physical column names to expressions over the normalized root's output slots.
     */
    public Plan generateIncrRefreshPlan(Plan sinkChild, IvmRewriteResult rewriteResult,
            IvmRewriteContext rewriteContext, ConnectContext connectContext,
            Map<String, Expression> externalColumnMapping) {
        IvmIncrRefreshContext refreshContext = new IvmIncrRefreshContext(
                rewriteContext.getMtmv(), connectContext, rewriteResult,
                rewriteContext.isIncludeExhaustedStreams());
        if (refreshContext.getMtmv().isIvmAppendOnlyDupTable()) {
            // An append-only detail MV holds the query's own rows, so its delta is the rows its base
            // tables appended, and the plan that produces it carries no sign, no sequence and no row-id.
            // Nothing below applies to it -- and nothing below may read it: the sequence prefix (a
            // meta-service version allocation in cloud mode), the MV's sequence column type, and the
            // row-id of the normalized root all belong to the layout only the unique-key model has. The
            // sink child is taken as it stands for the same reason: the adapter projects below detach and
            // reattach the hidden columns of that layout.
            Preconditions.checkState(!rewriteResult.isAggMv(),
                    "an append-only detail MV holds no aggregate");
            Optional<Plan> deltaPlan = IvmDupDeltaRewriter.generateIncrRefreshPlan(sinkChild, refreshContext,
                    rewriteContext.getIncrementalScopePartitionIds());
            if (rewriteContext.isDryRun()) {
                return deltaPlan.isPresent()
                        ? helper.finalizeDetailDryRunQuery(
                                sinkChild, deltaPlan.get(), refreshContext, externalColumnMapping)
                        : emptyDetailDryRunPlan(sinkChild, refreshContext, externalColumnMapping);
            }
            return deltaPlan.orElseGet(() -> emptyDeltaPlan(sinkChild, refreshContext));
        }
        Pair<Plan, List<LogicalProject<?>>> prefixChain = helper.detachAdaptProjectChain(sinkChild);
        Plan rootPlan = prefixChain.first;
        long sequencePrefix;
        if (rewriteContext.getSequencePrefix().isPresent()) {
            sequencePrefix = rewriteContext.getSequencePrefix().getAsLong();
        } else if (Config.isCloudMode()) {
            // In cloud mode, sequence prefix allocation requires an authoritative MetaService RPC
            // and must happen before NereidsPlanner#planWithLock acquires table read locks.
            throw new IllegalStateException(
                    "Cloud-mode incremental refresh requires a pre-allocated sequence prefix "
                            + "before planning for MTMV " + refreshContext.getMtmv().getName());
        } else {
            sequencePrefix = refreshContext.getMtmv().getNextSequencePrefix();
        }
        IvmDeltaRewriteState rewriteState = IvmDeltaRewriteState.forUniqueKeys(sinkChild, refreshContext,
                sequencePrefix, rewriteContext.getIncrementalScopePartitionIds());
        Optional<IvmDeltaRewriteResult> deltaResult = rewriteDelta(rootPlan, refreshContext, rewriteState);
        if (!deltaResult.isPresent()) {
            return rewriteContext.isDryRun()
                    ? emptyDryRunPlan(sinkChild, refreshContext, externalColumnMapping)
                    : emptyDeltaPlan(sinkChild, refreshContext);
        }
        // A non-empty delta reaches this point, and only an aggregate delta joins the MV's
        // old rows with the new delta. If the previous refresh txn committed but its data is
        // not yet visible (an MV partition's committed version is ahead of its visible
        // version), that join misses the old rows and the delta is permanently lost. Fail
        // here; the fallback chain recomputes from the base tables without reading old MV
        // state. EXPLAIN REFRESH is exempt: it only produces a plan and neither executes it
        // nor reads MV data.
        if (!rewriteContext.isExplain()
                && rewriteResult.isAggMv()
                && hasUnpublishedCommittedMvData(rewriteContext.getMtmv())) {
            throw new IvmException(IvmFailureReason.MV_COMMIT_NOT_VISIBLE,
                    "previous refresh txn committed but its MV data is not visible yet; "
                            + "aggregate delta would join stale old MV rows");
        }
        Plan deltaPlan = deltaResult.get().plan;
        IvmDeltaRewriteResult result = deltaResult.get();
        IvmDeltaRewriteResult mergedResult = new IvmDeltaRewriteResult(deltaPlan,
                helper.findSlotByName(deltaPlan.getOutput(), Column.IVM_DML_FACTOR_COL),
                helper.findSlotByName(deltaPlan.getOutput(), Column.SEQUENCE_COL), result.maxDeltaIndex);
        Slot rootRowId = IvmUtil.findRowIdSlot(rootPlan.getOutput(), "normalized plan root");
        if (!refreshContext.getRewriteResult().isDeterministic(rootRowId)) {
            mergedResult = helper.wrapDmlFactorWithRootNonDetGuard(mergedResult);
        }
        return helper.finalizeQuery(prefixChain, mergedResult, refreshContext, externalColumnMapping);
    }

    /**
     * The plan of a refresh that has nothing to write: it reads no rows, so the MV keeps the rows it has.
     */
    private static Plan emptyDeltaPlan(Plan sinkChild, IvmIncrRefreshContext refreshContext) {
        return new LogicalEmptyRelation(
                refreshContext.getConnectContext().getStatementContext().getNextRelationId(),
                sinkChild.getOutput());
    }

    /**
     * Builds an empty dry-run relation whose schema matches the finalized physical dry-run output
     * ({@code insertedColumns} plus {@code __DORIS_SEQUENCE_COL__} and {@code __DORIS_DELETE_SIGN__}),
     * so zero-row previews expose the same result-set headers as populated previews.
     */
    private Plan emptyDryRunPlan(Plan sinkChild, IvmIncrRefreshContext refreshContext,
            Map<String, Expression> externalColumnMapping) {
        MTMV mtmv = refreshContext.getMtmv();
        List<String> insertedColumns = mtmv.getInsertedColumnNames();
        Column seqCol = mtmv.getColumn(Column.SEQUENCE_COL);
        if (insertedColumns.isEmpty() || seqCol == null) {
            return emptyDeltaPlan(sinkChild, refreshContext);
        }
        ImmutableList.Builder<NamedExpression> outputs = buildEmptyDryRunInsertedOutputs(
                mtmv, insertedColumns, externalColumnMapping, 2);
        if (outputs == null) {
            return emptyDeltaPlan(sinkChild, refreshContext);
        }
        outputs.add(new SlotReference(StatementScopeIdGenerator.newExprId(), Column.SEQUENCE_COL,
                DataType.fromCatalogType(seqCol.getType()), seqCol.isAllowNull(), ImmutableList.of()));
        outputs.add(new SlotReference(StatementScopeIdGenerator.newExprId(), Column.DELETE_SIGN,
                TinyIntType.INSTANCE, false, ImmutableList.of()));
        return new LogicalEmptyRelation(
                refreshContext.getConnectContext().getStatementContext().getNextRelationId(),
                outputs.build());
    }

    /**
     * Builds an empty dry-run relation for an append-only detail MV matching its visible column schema,
     * target types, and slot origin metadata.
     */
    private Plan emptyDetailDryRunPlan(Plan sinkChild, IvmIncrRefreshContext refreshContext,
            Map<String, Expression> externalColumnMapping) {
        MTMV mtmv = refreshContext.getMtmv();
        List<String> insertedColumns = mtmv.getInsertedColumnNames();
        if (insertedColumns.isEmpty()) {
            return emptyDeltaPlan(sinkChild, refreshContext);
        }
        ImmutableList.Builder<NamedExpression> outputs = buildEmptyDryRunInsertedOutputs(
                mtmv, insertedColumns, externalColumnMapping, 0);
        if (outputs == null) {
            return emptyDeltaPlan(sinkChild, refreshContext);
        }
        return new LogicalEmptyRelation(
                refreshContext.getConnectContext().getStatementContext().getNextRelationId(),
                outputs.build());
    }

    private ImmutableList.Builder<NamedExpression> buildEmptyDryRunInsertedOutputs(MTMV mtmv,
            List<String> insertedColumns, Map<String, Expression> externalColumnMapping, int extraCapacity) {
        ImmutableList.Builder<NamedExpression> outputs = ImmutableList.builderWithExpectedSize(
                insertedColumns.size() + extraCapacity);
        for (String colName : insertedColumns) {
            Column col = mtmv.getColumn(colName);
            if (col == null) {
                return null;
            }
            DataType targetType = DataType.fromCatalogType(col.getType());
            Expression sourceExpr = externalColumnMapping.get(colName);
            Expression effectiveExpr = sourceExpr != null
                    ? helper.coerceToSinkColumnType(sourceExpr, targetType)
                    : null;
            if (effectiveExpr instanceof SlotReference) {
                outputs.add(((SlotReference) effectiveExpr)
                        .withExprId(StatementScopeIdGenerator.newExprId())
                        .withName(colName));
            } else {
                DataType effectiveType = effectiveExpr != null ? effectiveExpr.getDataType() : targetType;
                outputs.add(new SlotReference(StatementScopeIdGenerator.newExprId(), colName,
                        effectiveType, col.isAllowNull(), ImmutableList.of()));
            }
        }
        return outputs;
    }

    Optional<IvmDeltaRewriteResult> rewriteDelta(Plan plan, IvmIncrRefreshContext ctx,
            IvmDeltaRewriteState rewriteState) {
        IvmDeltaRewriteVisitor visitor = new IvmDeltaRewriteVisitor(
                new IvmLinearDeltaHandler(), new IvmJoinDeltaHandler(), new IvmAggDeltaHandler(), rewriteState);
        return visitor.rewritePlan(plan, ctx);
    }

    /**
     * A refresh txn assigns the next partition version when it commits, while the
     * partition's visible version only advances when the txn publishes. Any MV
     * partition whose committed version is still ahead of its visible version
     * therefore holds unpublished refresh data.
     */
    private boolean hasUnpublishedCommittedMvData(MTMV mtmv) {
        if (Config.isCloudMode()) {
            return false;
        }
        for (Partition partition : mtmv.getPartitions()) {
            if (partition.getCommittedVersion() > partition.getVisibleVersion()) {
                return true;
            }
        }
        return false;
    }

}
