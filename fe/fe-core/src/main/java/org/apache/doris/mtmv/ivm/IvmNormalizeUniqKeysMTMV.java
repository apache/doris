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
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.mtmv.MTMVPropertyUtil;
import org.apache.doris.mtmv.ivm.agg.IvmAggColumnKey;
import org.apache.doris.mtmv.ivm.agg.IvmAggFunctionRegistry;
import org.apache.doris.mtmv.ivm.agg.IvmAggMeta;
import org.apache.doris.mtmv.ivm.agg.IvmAggStateKey;
import org.apache.doris.mtmv.ivm.agg.IvmAggTarget;
import org.apache.doris.mtmv.ivm.agg.IvmAggTargetSpec;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.BitmapUnionCount;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.functions.agg.TopKFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ToBitmap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.UuidNumeric;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.logical.SupportChangelog;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Normalizes the MV define plan for IVM at both CREATE MV and REFRESH MV time.
 *
 * <h3>Example: aggregate MV rewrite</h3>
 * <p>Given MV definition:
 * <pre>{@code
 *   SELECT sum(v1+v2), count(v3+v4), avg(v5+v6), min(v7+v8)
 *   FROM t GROUP BY k1, k2
 * }</pre>
 *
 * <p>After IvmNormalizeUniqKeysMTMV the plan shape is:
 * <pre>{@code
 * ResultSink [row_id, visible outputs, hidden state cols]
 *   └── Project [
 *         __DORIS_IVM_ROW_ID__  = hash(k1, k2),
 *         k1, k2,
 *         sum(v1+v2),                       -- ordinal 0 visible (SUM)
 *         count(v3+v4),                     -- ordinal 1 visible (COUNT(expr), no hidden col)
 *         avg(v5+v6),                       -- ordinal 2 visible (AVG)
 *         min(v7+v8),                       -- ordinal 3 visible (MIN)
 *         __DORIS_IVM_AGG_COUNT_COL__,      -- group COUNT(*)
 *         __DORIS_IVM_AGG_0_COUNT__,        -- SUM:   hidden COUNT(v1+v2) (no hidden SUM; visible stores it)
 *         __DORIS_IVM_AGG_2_SUM__,          -- AVG:   hidden SUM(v5+v6)
 *         __DORIS_IVM_AGG_2_COUNT__,        -- AVG:   hidden COUNT(v5+v6)
 *         __DORIS_IVM_AGG_3_COUNT__         -- MIN:   hidden COUNT(v7+v8) (no hidden MIN; visible stores it)
 *       ]
 *         └── Aggregate [GROUP BY k1, k2]
 *               outputs: [k1, k2,
 *                 sum(v1+v2), count(v3+v4), avg(v5+v6), min(v7+v8),
 *                 COUNT(*),    COUNT(v1+v2),
 *                 SUM(v5+v6), COUNT(v5+v6),
 *                 COUNT(v7+v8)]
 *               └── Scan(t) with base-table row-id
 * }</pre>
 *
 * <h3>Hidden column strategy per aggregate type</h3>
 * <ul>
 *   <li><b>COUNT(*)</b>: no hidden columns (visible = global group count)</li>
 *   <li><b>COUNT(expr)</b>: no hidden columns (visible stores the count directly)</li>
 *   <li><b>SUM</b>: hidden COUNT only (visible stores SUM; COUNT for guard)</li>
 *   <li><b>AVG</b>: hidden SUM + COUNT (visible is AVG ≠ SUM or COUNT)</li>
 *   <li><b>MIN/MAX</b>: hidden COUNT only (visible stores extremal value)</li>
 * </ul>
 *
 * <h3>Scan-level row-id injection</h3>
 * <ul>
 *   <li>MOW (UNIQUE_KEYS + merge-on-write): hash(uk columns) → deterministic
 *   <li>Excluded AGG_KEYS table: hash(agg key columns) → deterministic
 *   <li>DUP_KEYS: row lsn column (__DORIS_ROW_LSN_COL__) is the identity key → deterministic.
 *       DUP tables with changelog always carry this hidden column at create time, so it is
 *       treated like a UNIQUE table's key columns.
 *   <li>Other key types: not supported, throws.
 * </ul>
 *
 * <p>Outer join null-side filling turns every column of the unmatched side to NULL. To let the
 * join compose the MV row-id as {@code hash(left_row_id, right_row_id)} without relying on the
 * child row-id being non-NULL (a real row may carry a NULL row-id once single-column MOW keys
 * are used directly), a constant-1 match flag column is injected on each null side of the outer
 * join: LOJ injects on the right, ROJ on the left, FULL on both. The join's null filling turns
 * the flag NULL for unmatched rows, so {@code hash(left_row_id, [left_flag], right_row_id,
 * [right_flag])} distinguishes an unmatched null-side row from a real row whose row-id is NULL.
 * The preserved side needs no flag: its rows are always real, so a NULL preserved-side row-id
 * can only be a real value. The flag is consumed by the compose project and never stored in the
 * MV.
 *
 * <h3>Supported plan nodes</h3>
 * OlapScan, filter, project, aggregate, inner/cross join, left/right/full outer join chain, result sink,
 * logical olap table sink. Nested outer joins on a null side are supported; their pre/post
 * snapshot calculation can produce a substantially larger incremental refresh plan.
 */
public class IvmNormalizeUniqKeysMTMV extends DefaultPlanRewriter<IvmNormalizeUniqKeysMTMV.NormalizeContext> {
    static final class NormalizeContext {
        private static final NormalizeContext ROOT = new NormalizeContext(true, false, false);

        private final boolean isFirstNonSink;
        private final boolean isInsideAggregate;
        private final boolean isInsideJoin;

        private NormalizeContext(boolean isFirstNonSink, boolean isInsideAggregate, boolean isInsideJoin) {
            this.isFirstNonSink = isFirstNonSink;
            this.isInsideAggregate = isInsideAggregate;
            this.isInsideJoin = isInsideJoin;
        }

        private NormalizeContext afterNonSink() {
            if (!isFirstNonSink) {
                return this;
            }
            return new NormalizeContext(false, isInsideAggregate, isInsideJoin);
        }

        private NormalizeContext enterAggregate() {
            if (isInsideAggregate) {
                return this;
            }
            return new NormalizeContext(isFirstNonSink, true, isInsideJoin);
        }

        private NormalizeContext enterJoin() {
            return new NormalizeContext(false, isInsideAggregate, true);
        }
    }

    // Outer-join null-side match flag columns (__DORIS_IVM_JOIN_{LEFT,RIGHT}_MATCH_COL__). Injected
    // as a constant 1 on the null side of an outer join; the join's null filling turns them NULL
    // for unmatched rows, so the compose hash can distinguish a real NULL child row-id from an
    // unmatched null-side row. Consumed by the compose project above the join, never stored.
    private static final String JOIN_LEFT_MATCH_COL = Column.IVM_HIDDEN_COLUMN_PREFIX + "JOIN_LEFT_MATCH_COL__";
    private static final String JOIN_RIGHT_MATCH_COL = Column.IVM_HIDDEN_COLUMN_PREFIX + "JOIN_RIGHT_MATCH_COL__";

    private IvmRewriteResult rewriteResult;
    private final IvmAggFunctionRegistry aggFunctionRegistry = IvmAggFunctionRegistry.INSTANCE;
    private boolean useFullKeys;
    // The IVM rewrite context of this statement; normalize only runs when it is present, so it needs no
    // presence checks of its own.
    private IvmRewriteContext ivmRewriteContext;
    // The query plan as it entered normalize; the MIN/MAX capacity auto-detection reads its leaves
    // and joins before any row-id columns are injected.
    private Plan inputPlan;
    // MIN/MAX capacity resolved once per statement (explicit property, or auto 0 for an
    // append-only plan, or the default).
    private Long resolvedMinMaxTopK;
    private Set<TableNameInfo> excludedTriggerTables = ImmutableSet.of();
    private final IdentityHashMap<Plan, List<Slot>> identityKeysByNode = new IdentityHashMap<>();
    private int sinkKeyCounter;
    private int unionIdxCounter;
    private int baseTableRowIdRenameCounter;

    /**
     * Normalizes a unique-key MV statement after {@link IvmNormalizeMTMV} selects its model.
     * Computes the write plan's signature and checks the existing baseline for incremental and partition refresh.
     */
    public Plan normalizeRoot(Plan plan, JobContext jobContext) {
        Plan result = normalize(plan, jobContext);
        if (result instanceof LogicalResultSink) {
            return result;
        }
        if (!(result instanceof LogicalOlapTableSink)) {
            throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                    "IVM MOW normalization requires a table or result sink, but found "
                            + result.getClass().getSimpleName());
        }

        IvmPlanSignature signature = new IvmPlanSignGenerator().generate(result);
        if (ivmRewriteContext.isIncrementalRefresh() || ivmRewriteContext.isPartitionsRefresh()) {
            validatePlanSignature(ivmRewriteContext.getMtmv(), signature);
        }
        rewriteResult.setPlanSignature(signature);
        return result;
    }

    private void validatePlanSignature(MTMV mtmv, IvmPlanSignature currentSignature) {
        String storedSignature = mtmv.getIvmInfo().getPlanSignature();
        if (storedSignature == null || storedSignature.equals(currentSignature.getSha256())) {
            return;
        }
        String detail = IvmFailureClassifier.PLAN_SIGNATURE_MISMATCH_MSG_PREFIX + mtmv.getName()
                + ", storedSignature=" + storedSignature
                + ", currentSignature=" + currentSignature.getSha256()
                + ", currentCanonical=" + currentSignature.getCanonicalString()
                + ", currentPlan=" + currentSignature.getPlanTree()
                + ". Run REFRESH MATERIALIZED VIEW " + mtmv.getName()
                + " COMPLETE to rebuild the IVM layout baseline and publish its matching signature.";
        throw new IvmException(IvmFailureReason.PLAN_SIGNATURE_MISMATCH, detail);
    }

    /**
     * Rewrites {@code plan} into the hidden layout a unique-key IVM MV is maintained through.
     *
     * <p>The table model has already been settled and recorded by {@link IvmNormalizeMTMV}, which is
     * the only production caller: what is left here is the layout itself, which is why this rewriter
     * knows nothing about any other model.
     */
    @VisibleForTesting
    public Plan normalize(Plan plan, JobContext jobContext) {
        StatementContext statementContext = jobContext.getCascadesContext().getStatementContext();
        ivmRewriteContext = statementContext.getIvmRewriteContext().orElse(null);
        if (ivmRewriteContext == null) {
            // Not an IVM rewrite: nothing to normalize.
            return plan;
        }
        // Idempotency: whoever publishes the result sets this on the statement's IvmRewriteResult, so a
        // re-entry -- the rewritten plan reaching the rule again, say -- normalizes nothing twice.
        IvmRewriteResult rewriteResult = jobContext.getCascadesContext().getOrCreateIvmRewriteResult();
        if (rewriteResult.isNormalizeRewritten()) {
            return plan;
        }
        this.rewriteResult = rewriteResult;
        this.inputPlan = plan;
        excludedTriggerTables = statementContext.getExcludedTriggerTables();
        this.useFullKeys = resolveUseFullKeys();
        Plan result = plan.accept(this, NormalizeContext.ROOT);
        validateAggStateColumnsPersisted(result);
        return result;
    }

    /**
     * The MIN/MAX top-K capacity of this MV, resolved once per statement.
     *
     * <p>An explicit {@code ivm_minmax_top_k} always wins, including an explicit 0. Otherwise the
     * plan shape decides: an append-only changelog whose joins only produce appends can never
     * retract a non-NULL value, so the extreme alone is enough (0). Any other plan keeps the
     * default capacity so deleting the current extreme stays derivable.
     *
     * <p>The resolved value is recorded on the rewrite context so CREATE can persist it; later
     * refreshes read the persisted property instead of re-deriving it.
     */
    private long resolveMinMaxTopK(List<Alias> aggAliases) {
        boolean hasExtremal = aggAliases.stream()
                .anyMatch(alias -> alias.child() instanceof Min || alias.child() instanceof Max);
        if (!hasExtremal) {
            return 0;
        }
        if (resolvedMinMaxTopK != null) {
            return resolvedMinMaxTopK;
        }
        Long explicit = ivmRewriteContext.getMinMaxTopK();
        if (explicit == null) {
            // CREATE has no MV yet, so its capacity can only come from the context. Later
            // statements (incremental refresh, EXPLAIN) read it from the MV's own properties,
            // which are what CREATE persisted; otherwise the delta would re-resolve a different K
            // and fail the layout signature check.
            MTMV mtmv = ivmRewriteContext.getMtmv();
            if (mtmv != null) {
                explicit = MTMVPropertyUtil.getIvmMinMaxTopK(mtmv.getMvProperties()).orElse(null);
            }
        }
        long topK = explicit != null
                ? explicit
                : (isAppendOnlyInnerJoinPlan(inputPlan) ? 0 : IvmUtil.DEFAULT_MINMAX_TOP_K);
        // The bounded top-K state is built on min_topk/max_topk, which accept a fixed set of value
        // types. A MIN/MAX over anything else keeps the extreme-plus-count state that a capacity of
        // one describes, so the capacity resolves to 1 the same way an append-only plan resolves to
        // 0. Like that one, the answer is persisted, so the property and the state agree.
        if (topK > 1 && !extremalArgumentsSupportTopK(aggAliases)) {
            topK = 1;
        }
        resolvedMinMaxTopK = topK;
        ivmRewriteContext.setResolvedMinMaxTopK(topK);
        return topK;
    }

    /**
     * Whether every MIN/MAX argument can be maintained by the bounded top-K state.
     *
     * <p>A value type the top-K aggregate does not accept (ARRAY, VARBINARY, ...) is still
     * maintainable by the extreme-plus-count state, which is what a capacity of one means.
     */
    private static boolean extremalArgumentsSupportTopK(List<Alias> aggAliases) {
        for (Alias alias : aggAliases) {
            Expression function = alias.child();
            if ((function instanceof Min || function instanceof Max)
                    && !TopKFunction.isSupportedValueType(
                            TopKFunction.normalizeValueType(function.child(0).getDataType()))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when every leaf scan reads an append-only changelog and every join is INNER/CROSS.
     *
     * <p>Both halves are premises, not guarantees: an append-only changelog can still carry a
     * DELETE (a DUP table with changelog accepts one), which is why the extreme-only mode falls
     * back when the delete side sees a non-NULL value. The scan half is answered by
     * {@link SupportChangelog#isChangelogAppendOnly()}, the same contract the append-only detail
     * model uses in {@link org.apache.doris.nereids.rules.analysis.IvmNormalizeMTMV#judgeKeysType},
     * so external connectors answer for themselves.
     */
    private static boolean isAppendOnlyInnerJoinPlan(Plan plan) {
        return !plan.anyMatch(node -> {
            if (node instanceof LogicalJoin) {
                JoinType joinType = ((LogicalJoin<?, ?>) node).getJoinType();
                return joinType != JoinType.INNER_JOIN && joinType != JoinType.CROSS_JOIN;
            }
            return node instanceof SupportChangelog
                    && !((SupportChangelog) node).isChangelogAppendOnly();
        });
    }

    private boolean resolveUseFullKeys() {
        if (ivmRewriteContext.getUseFullKeys() != null) {
            return ivmRewriteContext.getUseFullKeys();
        }
        // CREATE has no MV yet, so its full-keys setting can only come from the context. Later statements
        // read it from the MV's own properties, which are what CREATE persisted.
        MTMV mtmv = ivmRewriteContext.getMtmv();
        if (mtmv != null) {
            return MTMVPropertyUtil.isIvmUseFullKeys(mtmv.getMvProperties());
        }
        return false;
    }

    // unsupported: any plan node not explicitly whitelisted below
    @Override
    public Plan visit(Plan plan, NormalizeContext context) {
        throw IvmNormalizeCommonChecker.unsupportedNode(plan);
    }

    // whitelisted: only OlapScan — inject IVM row-id at index 0
    @Override
    public Plan visitLogicalOlapScan(LogicalOlapScan scan, NormalizeContext context) {
        OlapTable table = scan.getTable();
        ScanRowId scanRowId = computeScanRowIdAndKeys(table, scan);
        IvmUtil.validateChangelogEnabled(excludedTriggerTables, scan);
        Alias rowIdAlias = new Alias(scanRowId.mergedRowIdExpr, Column.IVM_ROW_ID_COL);
        rewriteResult.addRowId(rowIdAlias.toSlot(), scanRowId.deterministic);
        // When the scanned table's only key column is its own IVM row-id (a cascading MV
        // whose hidden identity-key columns are absent from the scan output) and it is under
        // a join, alias that base-table row-id under a renamed column so it survives the
        // project as a real output slot and can be used as an identity key without colliding
        // with the injected row-id name.
        Alias renamedBaseRowIdAlias = useFullKeys && !context.isInsideAggregate
                && context.isInsideJoin && scanRowId.baseTableRowId.isPresent()
                ? new Alias(scanRowId.baseTableRowId.get(),
                        Column.IVM_HIDDEN_COLUMN_PREFIX + baseTableRowIdRenameCounter++
                                + Column.IVM_BASE_ROW_ID_COL_SUFFIX)
                : null;
        ImmutableList.Builder<NamedExpression> outputsBuilder = ImmutableList.<NamedExpression>builder()
                .add(rowIdAlias);
        if (renamedBaseRowIdAlias != null) {
            outputsBuilder.add(renamedBaseRowIdAlias);
        }
        outputsBuilder.addAll(scan.getOutput().stream()
                .filter(slot -> !IvmUtil.isIvmHiddenColumn(slot.getName())
                        && !IvmUtil.isBaseScanStorageColumnToMask(slot.getName()))
                .collect(ImmutableList.toImmutableList()));
        List<NamedExpression> outputs = outputsBuilder.build();
        LogicalProject<?> result = new LogicalProject<>(outputs, scan);
        if (useFullKeys && !context.isInsideAggregate) {
            // remainKeys excludes the base table's own row-id column, so cascading
            // MVs never accumulate ancestor row-id columns in their unique keys.
            // When no business key survives (only the scanned MV's own row-id is
            // visible), the renamed base-table row-id is kept as an identity key,
            // ahead of the remaining business keys.
            List<Slot> identityKeys = renamedBaseRowIdAlias == null ? scanRowId.remainKeys
                    : ImmutableList.<Slot>builder()
                            .add(renamedBaseRowIdAlias.toSlot())
                            .addAll(scanRowId.remainKeys)
                            .build();
            identityKeysByNode.put(result, identityKeys);
        }
        return result;
    }

    @Override
    public Plan visitLogicalOlapTableStreamScan(LogicalOlapTableStreamScan scan, NormalizeContext context) {
        throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                "IVM normalize does not support LogicalOlapTableStreamScan");
    }

    // whitelisted: one-row relation — its single row has a stable row-id within this plan node.
    @Override
    public Plan visitLogicalOneRowRelation(LogicalOneRowRelation oneRowRelation, NormalizeContext context) {
        Alias rowIdAlias = new Alias(new LargeIntLiteral(BigInteger.ONE), Column.IVM_ROW_ID_COL);
        rewriteResult.addRowId(rowIdAlias.toSlot(), true);
        List<NamedExpression> outputs = ImmutableList.<NamedExpression>builder()
                .add(rowIdAlias)
                .addAll(oneRowRelation.getProjects())
                .build();
        return oneRowRelation.withRelationIdAndProjects(oneRowRelation.getRelationId(), outputs);
    }

    // whitelisted: project — recurse into child, then propagate row-id if not already present
    @Override
    public Plan visitLogicalProject(LogicalProject<? extends Plan> project, NormalizeContext context) {
        IvmNormalizeCommonChecker.checkProject(project);
        Plan newChild = project.child().accept(this, context);
        List<NamedExpression> baseOutputs = materializeDroppedAggState(
                rewriteOutputsWithIvmHiddenColumns(newChild, project.getProjects(), context.isFirstNonSink));

        List<Slot> childKeys = useFullKeys && !context.isInsideAggregate
                ? identityKeysByNode.get(newChild) : null;
        List<Slot> projectKeys = ImmutableList.of();
        List<NamedExpression> finalOutputs = baseOutputs;
        if (childKeys != null && !childKeys.isEmpty()) {
            List<NamedExpression> extendedOutputs = new ArrayList<>(baseOutputs);
            List<Slot> survivingKeys = new ArrayList<>();
            for (Slot keySlot : childKeys) {
                NamedExpression projected = findProjectedKey(baseOutputs, keySlot);
                if (projected != null) {
                    if (!projected.getExprId().equals(keySlot.getExprId())) {
                        rewriteResult.recordIdentityKeyOrigin(projected.getExprId(), keySlot.getExprId());
                    }
                    survivingKeys.add(projected.toSlot());
                } else if (IvmUtil.isIvmHiddenColumn(keySlot.getName())) {
                    // Already materialized by a lower layer: keep the hidden key slot as is.
                    survivingKeys.add(keySlot);
                } else {
                    // An unprojected business key is materialized here as a hidden key column
                    // instead of being passed through: the result sink (CREATE) and the
                    // olap-table sink (refresh) then see the same hidden layout and agree on
                    // the hidden column names. Keys are matched by slot identity, so a
                    // same-named key from another table (e.g. r.id next to an output l.id)
                    // still gets its own hidden column.
                    Alias hiddenAlias = materializeHiddenKey(keySlot);
                    extendedOutputs.add(hiddenAlias);
                    survivingKeys.add(hiddenAlias.toSlot());
                }
            }
            finalOutputs = ImmutableList.copyOf(extendedOutputs);
            projectKeys = survivingKeys;
        }

        Plan result;
        if (newChild == project.child() && finalOutputs.equals(project.getProjects())) {
            result = project;
        } else {
            result = project.withProjectsAndChild(finalOutputs, newChild);
        }
        if (useFullKeys && !context.isInsideAggregate) {
            identityKeysByNode.put(result, projectKeys);
        }
        return result;
    }

    private NamedExpression findProjectedKey(List<NamedExpression> outputs, Slot keySlot) {
        for (NamedExpression output : outputs) {
            if (output instanceof Slot && output.getExprId().equals(keySlot.getExprId())) {
                return output;
            }
            if (output instanceof Alias && ((Alias) output).child().equals(keySlot)) {
                return output;
            }
        }
        return null;
    }

    /**
     * Materializes an unprojected identity key under a unique hidden key column name. The
     * same helper is used by the project layer (where refresh and CREATE plans first drop a
     * key) and by the sink (direct-child fallback), so both paths agree on hidden names.
     *
     * <p>Note: the returned alias owns a fresh ExprId, so a later delta rewrite cannot match
     * the hidden column to the original key slot by identity; it resolves it through the
     * hidden column name (see the agg handler's sanitized-name fallback).
     */
    private Alias materializeHiddenKey(Slot keySlot) {
        String hiddenName = Column.IVM_KEY_COL_PREFIX + (++sinkKeyCounter) + "_"
                + IvmUtil.sanitizeIvmKeyName(keySlot.getName()) + "_COL__";
        Alias alias = new Alias(keySlot, hiddenName);
        rewriteResult.recordIdentityKeyOrigin(alias.getExprId(), keySlot.getExprId());
        return alias;
    }

    @Override
    public Plan visitLogicalFilter(LogicalFilter<? extends Plan> filter, NormalizeContext context) {
        Plan result = filter.withChildren(child -> child.accept(this, context.afterNonSink()));
        if (useFullKeys && !context.isInsideAggregate) {
            identityKeysByNode.put(result, identityKeysByNode.get(result.child(0)));
        }
        return result;
    }

    @Override
    public Plan visitLogicalSubQueryAlias(LogicalSubQueryAlias<? extends Plan> alias, NormalizeContext context) {
        Plan result = alias.withChildren(child -> child.accept(this, context.afterNonSink()));
        if (useFullKeys && !context.isInsideAggregate) {
            identityKeysByNode.put(result, identityKeysByNode.get(result.child(0)));
        }
        return result;
    }

    /**
     * Handles inner join / cross join / left/right/full outer join normalization.
     *
     * <ol>
     *   <li>Validates join type is INNER_JOIN, CROSS_JOIN, LEFT/RIGHT/FULL_OUTER_JOIN</li>
     *   <li>Normalizes nested outer joins on either side; null-side pre/post snapshots may make the
     *       incremental refresh plan substantially larger</li>
     *   <li>Normalizes both children (first non-sink = false)</li>
     *   <li>Composes a single row_id = hash(left_row_id, right_row_id)</li>
     *   <li>Wraps with Project that replaces child row_id slots with the composed one</li>
     * </ol>
     *
     * <p>The composed row_id is deterministic iff both children's row_ids are deterministic.
     * Child row_id slots are removed from the output to prevent merge conflicts in
     * {@link #collectIvmHiddenSlots} when multiple {@code __DORIS_IVM_ROW_ID_COL__} exist.
     * The child entries in {@code rowIdDeterminism} are kept (not cleared) so that the
     * strategy phase can look up individual child row_id determinism.
     */
    @Override
    public Plan visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join, NormalizeContext context) {
        JoinType joinType = join.getJoinType();
        IvmNormalizeCommonChecker.checkJoin(join, IvmNormalizeCommonChecker.UNIQ_JOIN_TYPES);
        NormalizeContext childContext = context.enterJoin();
        Plan newLeft = join.left().accept(this, childContext);
        Plan newRight = join.right().accept(this, childContext);

        // Inject a constant-1 match flag on each null side of an outer join (LOJ: right,
        // ROJ: left, FULL: both; inner/cross: none). The join's null filling turns the flag
        // NULL for unmatched rows, so the compose hash can distinguish a real NULL child
        // row-id from an unmatched null-side row. The preserved side needs no flag: its rows
        // are always real, so a NULL preserved-side row-id can only be a real value.
        // The flag is consumed by the compose project above the join and never stored in the MV.
        List<Slot> leftKeys = useFullKeys && !context.isInsideAggregate
                ? identityKeysByNode.get(newLeft) : null;
        List<Slot> rightKeys = useFullKeys && !context.isInsideAggregate
                ? identityKeysByNode.get(newRight) : null;
        boolean flagOnLeft = isNullSideOnLeft(joinType);
        boolean flagOnRight = isNullSideOnRight(joinType);
        if (flagOnLeft) {
            newLeft = addJoinNullSideMatchedColumn(newLeft, JOIN_LEFT_MATCH_COL);
            if (leftKeys != null) {
                identityKeysByNode.put(newLeft, leftKeys);
            }
        }
        if (flagOnRight) {
            newRight = addJoinNullSideMatchedColumn(newRight, JOIN_RIGHT_MATCH_COL);
            if (rightKeys != null) {
                identityKeysByNode.put(newRight, rightKeys);
            }
        }
        LogicalJoin<Plan, Plan> newJoin = (LogicalJoin<Plan, Plan>) join.withChildren(newLeft, newRight);

        // Find left and right row_id slots from children's output
        Slot leftRowIdSlot = IvmUtil.findRowIdSlot(newLeft.getOutput(), "left child of join");
        Slot rightRowIdSlot = IvmUtil.findRowIdSlot(newRight.getOutput(), "right child of join");

        // Look up each child's row_id determinism from the accumulated map
        boolean leftDet = rewriteResult.isDeterministic(leftRowIdSlot);
        boolean rightDet = rewriteResult.isDeterministic(rightRowIdSlot);
        // Aggregate MVs rebuild the final MV row-id from group-by keys. Child outer join row-ids only feed signed
        // aggregate input rows, so retained-side determinism is not required below the aggregate.
        if (joinType.isOuterJoin() && !context.isInsideAggregate) {
            // If one side may be filled as NULL by an outer join, null-side repair rows
            // are keyed by the opposite side row_id plus NULL. That opposite row_id must be stable
            // across refreshes. FULL OUTER JOIN applies this rule to both sides.
            checkOuterJoinDeterministicRowId(joinType, leftDet, rightDet);
        }

        // Compose join row_id = hash(left_row_id, [left_flag], right_row_id, [right_flag]).
        // A null-side match flag is NULL exactly when that side was filled as NULL by the outer
        // join, so the hash encoding distinguishes an unmatched null-side row from a real row
        // whose row-id is NULL. buildRowIdHash encodes each argument as (nvl(value,''), isnull(value)),
        // so flag 1 vs NULL produce different encodings.
        ImmutableList.Builder<Expression> rowIdKeys = ImmutableList.builderWithExpectedSize(4);
        rowIdKeys.add(leftRowIdSlot);
        if (flagOnLeft) {
            rowIdKeys.add(IvmDeltaRewriteHelper.INSTANCE.findSlotByName(
                    newJoin.getOutput(), JOIN_LEFT_MATCH_COL));
        }
        rowIdKeys.add(rightRowIdSlot);
        if (flagOnRight) {
            rowIdKeys.add(IvmDeltaRewriteHelper.INSTANCE.findSlotByName(
                    newJoin.getOutput(), JOIN_RIGHT_MATCH_COL));
        }
        Expression joinRowIdExpr = IvmUtil.buildRowIdHash(rowIdKeys.build());
        Alias joinRowIdAlias = new Alias(joinRowIdExpr, Column.IVM_ROW_ID_COL);

        // Build Project output: [composedRowId, joinOutput minus child row_ids and match flags]
        ImmutableList.Builder<NamedExpression> projectOutputs = ImmutableList.builder();
        projectOutputs.add(joinRowIdAlias);
        for (Slot slot : newJoin.getOutput()) {
            if (!Column.IVM_ROW_ID_COL.equals(slot.getName())
                    && !JOIN_LEFT_MATCH_COL.equals(slot.getName())
                    && !JOIN_RIGHT_MATCH_COL.equals(slot.getName())) {
                projectOutputs.add(slot);
            }
        }

        // Add composed row_id to map (don't clear — child entries are kept for strategy lookup)
        rewriteResult.addRowId(joinRowIdAlias.toSlot(), leftDet && rightDet);
        LogicalProject<?> result = new LogicalProject<>(projectOutputs.build(), newJoin);
        if (useFullKeys && !context.isInsideAggregate) {
            List<Slot> joinKeys = new ArrayList<>();
            if (leftKeys != null) {
                joinKeys.addAll(leftKeys);
            }
            if (rightKeys != null) {
                joinKeys.addAll(rightKeys);
            }
            identityKeysByNode.put(result, joinKeys);
        }
        return result;
    }

    /**
     * Wrap a join child with a Project that appends a constant-1 match flag column. The flag is
     * injected on the null side of an outer join; the join's null filling makes it NULL for
     * unmatched rows. The appended flag survives the join output and is consumed by the compose
     * project above the join.
     */
    private LogicalProject<?> addJoinNullSideMatchedColumn(Plan child, String flagColumnName) {
        ImmutableList.Builder<NamedExpression> outputs = ImmutableList.builderWithExpectedSize(
                child.getOutput().size() + 1);
        outputs.addAll(child.getOutput());
        outputs.add(new Alias(new TinyIntLiteral((byte) 1), flagColumnName));
        return new LogicalProject<>(outputs.build(), child);
    }

    /**
     * Handles UNION ALL normalization.
     *
     * <p>Validates: only UNION ALL (rejects DISTINCT), no constant expression arms.
     *
     * <p>For each child arm:
     * <ol>
     *   <li>Normalizes the child (injects row_id at scan/join level)</li>
     *   <li>Wraps with a Project that computes {@code hash(arm_index, child_row_id)} as the
     *       new row_id — the arm_index literal prevents cross-arm row_id collision (e.g. self-union)</li>
     *   <li>Strips the original child row_id from the output</li>
     * </ol>
     *
     * <p>Then rebuilds the UNION with an additional union-level row_id output column prepended.
     * The union row_id is deterministic iff all arms' row_ids are deterministic.
     */
    @Override
    public Plan visitLogicalUnion(LogicalUnion union, NormalizeContext context) {
        IvmNormalizeCommonChecker.checkUnion(union);

        NormalizeContext childContext = context.afterNonSink();
        boolean useUnionKeys = useFullKeys && !context.isInsideAggregate;
        int unionIdx = useUnionKeys ? unionIdxCounter++ : -1;

        // Pass 1: normalize children and collect each arm's identity keys.
        List<Plan> normalizedChildren = new ArrayList<>();
        List<List<Slot>> armKeys = new ArrayList<>();
        int maxKeys = 0;
        for (int i = 0; i < union.children().size(); i++) {
            Plan normalizedChild = union.child(i).accept(this, childContext);
            normalizedChildren.add(normalizedChild);
            List<Slot> keys = useUnionKeys ? identityKeysByNode.get(normalizedChild) : ImmutableList.of();
            if (keys == null) {
                keys = ImmutableList.of();
            }
            armKeys.add(keys);
            maxKeys = Math.max(maxKeys, keys.size());
        }
        List<DataType> posTypes = useUnionKeys ? computeUnionPositionalTypes(armKeys, maxKeys) : ImmutableList.of();

        // Pass 2: wrap each arm with row_id + arm_index + positional keys.
        List<Plan> newChildren = new ArrayList<>();
        List<List<SlotReference>> newChildrenOutputs = new ArrayList<>();
        boolean allDet = true;
        for (int i = 0; i < normalizedChildren.size(); i++) {
            Plan normalizedChild = normalizedChildren.get(i);
            Slot childRowId = IvmUtil.findRowIdSlot(normalizedChild.getOutput(),
                    "child " + i + " of union");
            allDet &= rewriteResult.isDeterministic(childRowId);

            Expression hashExpr = IvmUtil.buildRowIdHash(
                    ImmutableList.of(new IntegerLiteral(i), childRowId));
            Alias hashAlias = new Alias(hashExpr, Column.IVM_ROW_ID_COL);

            ImmutableList.Builder<NamedExpression> projOutputs = ImmutableList.builder();
            projOutputs.add(hashAlias);
            if (useUnionKeys) {
                projOutputs.add(new Alias(new TinyIntLiteral((byte) i),
                        Column.IVM_UNION_ARM_INDEX_COL_PREFIX + unionIdx + "_COL__"));
                for (int p = 0; p < maxKeys; p++) {
                    DataType posType = posTypes.get(p);
                    String posName = Column.IVM_UNION_KEY_COL_PREFIX + unionIdx + "_" + p + "_COL__";
                    Expression keyExpr = p < armKeys.get(i).size()
                            ? armKeys.get(i).get(p) : new NullLiteral(posType);
                    if (!keyExpr.getDataType().equals(posType)) {
                        keyExpr = new Cast(keyExpr, posType);
                    }
                    projOutputs.add(new Alias(keyExpr, posName));
                }
            }
            for (Slot slot : normalizedChild.getOutput()) {
                if (!Column.IVM_ROW_ID_COL.equals(slot.getName())) {
                    projOutputs.add(slot);
                }
            }
            LogicalProject<Plan> hashedChild = new LogicalProject<>(projOutputs.build(), normalizedChild);
            newChildren.add(hashedChild);

            List<SlotReference> childMapping = new ArrayList<>();
            childMapping.add((SlotReference) hashedChild.getOutput().get(0));
            if (useUnionKeys) {
                childMapping.add((SlotReference) hashedChild.getOutput().get(1));
                for (int p = 0; p < maxKeys; p++) {
                    childMapping.add((SlotReference) hashedChild.getOutput().get(2 + p));
                }
            }
            childMapping.addAll(union.getRegularChildrenOutputs().get(i));
            newChildrenOutputs.add(childMapping);
        }

        // Create union-level row_id output
        SlotReference unionRowId = new SlotReference(
                StatementScopeIdGenerator.newExprId(),
                Column.IVM_ROW_ID_COL, LargeIntType.INSTANCE, false, ImmutableList.of());
        rewriteResult.addRowId(unionRowId, allDet);

        // Rebuild UNION: [union_row_id, (arm_index, positional keys), ...original_outputs]
        ImmutableList.Builder<NamedExpression> newOutputs = ImmutableList.builder();
        newOutputs.add(unionRowId);
        List<Slot> unionIdentityKeys = new ArrayList<>();
        if (useUnionKeys) {
            SlotReference armIdxOut = new SlotReference(StatementScopeIdGenerator.newExprId(),
                    Column.IVM_UNION_ARM_INDEX_COL_PREFIX + unionIdx + "_COL__",
                    TinyIntType.INSTANCE, false, ImmutableList.of());
            newOutputs.add(armIdxOut);
            unionIdentityKeys.add(armIdxOut);
            for (int p = 0; p < maxKeys; p++) {
                SlotReference posOut = new SlotReference(StatementScopeIdGenerator.newExprId(),
                        Column.IVM_UNION_KEY_COL_PREFIX + unionIdx + "_" + p + "_COL__",
                        posTypes.get(p), true, ImmutableList.of());
                newOutputs.add(posOut);
                unionIdentityKeys.add(posOut);
            }
        }
        newOutputs.addAll(union.getOutputs());

        Plan result = union.withNewOutputsChildrenAndConstExprsList(
                newOutputs.build(), newChildren, newChildrenOutputs, union.getConstantExprsList());
        if (useUnionKeys) {
            identityKeysByNode.put(result, unionIdentityKeys);
        }
        return result;
    }

    private List<DataType> computeUnionPositionalTypes(List<List<Slot>> armKeys, int maxKeys) {
        List<DataType> posTypes = new ArrayList<>(maxKeys);
        for (int p = 0; p < maxKeys; p++) {
            List<DataType> typesAtPos = new ArrayList<>();
            for (List<Slot> keys : armKeys) {
                if (p < keys.size()) {
                    typesAtPos.add(keys.get(p).getDataType());
                }
            }
            DataType commonType = TypeCoercionUtils.findWiderCommonType(typesAtPos, false, false)
                    .orElse(VarcharType.SYSTEM_DEFAULT);
            posTypes.add(ColumnDefinition.isEligibleKeyType(commonType) ? commonType : VarcharType.SYSTEM_DEFAULT);
        }
        return posTypes;
    }

    @Override
    public Plan visitLogicalRepeat(LogicalRepeat<? extends Plan> repeat, NormalizeContext context) {
        if (!context.isInsideAggregate) {
            throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                    "IVM does not support LogicalRepeat outside aggregate.");
        }
        Plan newChild = repeat.child().accept(this, context.afterNonSink());
        return repeat.withChildren(ImmutableList.of(newChild));
    }

    /**
     * Handles aggregate MV normalization. Post-NormalizeAggregate plan shape:
     * {@code Project(top) → Aggregate(normalized) → Project(bottom) → ... → Scan}
     *
     * <p>This method:
     * <ol>
     *   <li>Recurses into child (injects base scan row-id, unused at agg level)</li>
     *   <li>Validates and normalizes all aggregate functions via {@link IvmAggFunctionRegistry}</li>
     *   <li>Adds hidden state aggregate columns to the Aggregate output</li>
     *   <li>Wraps with a Project that computes row-id = hash(group keys) or constant</li>
     *   <li>Stores {@link IvmAggMeta} in {@link IvmRewriteResult}</li>
     * </ol>
     *
     * <p>Returns: {@code Project(ivm hidden cols + original agg outputs) → Aggregate(with hidden aggs)}
     */
    @Override
    public Plan visitLogicalAggregate(LogicalAggregate<? extends Plan> agg, NormalizeContext context) {
        if (!context.isFirstNonSink) {
            throw new IvmException(IvmFailureReason.AGG_UNSUPPORTED,
                    "IVM aggregate must be the top-level operator (only sinks and projects allowed above it)");
        }
        Plan newChild = agg.child().accept(this, context.enterAggregate().afterNonSink());

        // After NormalizeAggregate, outputs are: group-by key Slots + Alias(AggFunc)
        List<NamedExpression> origOutputs = rewriteCountDistinctToBitmap(agg.getOutputExpressions(), newChild);
        List<Expression> groupByExprs = agg.getGroupByExpressions();
        boolean scalarAgg = groupByExprs.isEmpty();

        List<Alias> aggAliases = new ArrayList<>();
        for (NamedExpression output : origOutputs) {
            if (output instanceof Slot) {
                // group-by key slot — validated but not collected separately
            } else if (output instanceof Alias && ((Alias) output).child() instanceof AggregateFunction) {
                aggAliases.add((Alias) output);
            } else {
                throw new IvmException(IvmFailureReason.AGG_UNSUPPORTED,
                        "IVM: unexpected expression in normalized aggregate output: " + output);
            }
        }

        // Build hidden aggregate expressions and IvmAggTarget metadata
        // __DORIS_IVM_AGG_COUNT_COL__ = COUNT(*) for group multiplicity
        Alias groupCountAlias = new Alias(new Count(), Column.IVM_AGG_COUNT_COL);

        List<NamedExpression> hiddenAggOutputs = new ArrayList<>();
        hiddenAggOutputs.add(groupCountAlias);
        // Aggregate outputs that only derive another state column (K <= 1's COUNT_AT_MIN) are kept
        // apart and appended last: the delta apply rebuilds the aggregate output positionally and
        // skips them, which only stays aligned when they trail every other column.
        List<NamedExpression> internalAggOutputs = new ArrayList<>();

        // Legacy v1/v2 element types (DATE/DATETIME/DECIMALV2) are rejected at CREATE and
        // INCREMENTAL time, but allowed during COMPLETE/PARTITIONS/NORMALIZE rebuilds of an
        // existing IVM so toggling enable_date_conversion / enable_decimal_conversion does not
        // block full rebuilds where BindSink and rewriteIvmHiddenOutput coerce visible and hidden
        // columns to the stored MV types.
        boolean allowLegacyTypes = !ivmRewriteContext.isCreate() && !ivmRewriteContext.isIncrementalRefresh();

        // Pass 1: register every visible aggregate output into the unified column pool, so a later
        // target can reuse an existing visible column as its hidden state (e.g. AVG(x) reuses the
        // visible SUM(x) column) instead of creating a duplicate hidden column.
        Map<IvmAggColumnKey, Slot> aggColumnPool = new LinkedHashMap<>();
        for (int i = 0; i < aggAliases.size(); i++) {
            AggregateFunction func = (AggregateFunction) aggAliases.get(i).child();
            Expression arg = (func instanceof Count && ((Count) func).isCountStar())
                    ? null : func.child(0);
            aggColumnPool.putIfAbsent(
                    IvmAggColumnKey.of(aggFunctionRegistry.kindOf(func, allowLegacyTypes), arg),
                    aggAliases.get(i).toSlot());
        }

        // Pass 2: build targets, reusing pooled columns where the hidden state expression matches.
        long minMaxTopK = resolveMinMaxTopK(aggAliases);
        List<IvmAggTarget> aggTargets = new ArrayList<>();
        List<IvmAggTargetSpec> aggTargetSpecs = new ArrayList<>();
        for (int i = 0; i < aggAliases.size(); i++) {
            Alias origAlias = aggAliases.get(i);
            AggregateFunction aggFunc = (AggregateFunction) origAlias.child();
            // The registry chooses the aggregate processor. The processor owns the hidden state set for its
            // function, so adding a new aggregate function should only require a new processor registration.
            IvmAggTargetSpec aggTargetSpec = aggFunctionRegistry.buildTargetSpec(
                    i, aggFunc, origAlias, aggColumnPool, hiddenAggOutputs, internalAggOutputs,
                    minMaxTopK, allowLegacyTypes);
            aggTargetSpecs.add(aggTargetSpec);
            aggTargets.add(aggTargetSpec.toPlaceholderTarget());
        }

        // Build new Aggregate with hidden agg outputs AFTER original outputs
        ImmutableList.Builder<NamedExpression> newAggOutputs = ImmutableList.builder();
        newAggOutputs.addAll(origOutputs);
        newAggOutputs.addAll(hiddenAggOutputs);
        newAggOutputs.addAll(internalAggOutputs);
        LogicalAggregate<Plan> newAgg = agg.withAggOutputChild(newAggOutputs.build(), newChild);
        if (agg.getSourceRepeat().isPresent()) {
            Optional<LogicalRepeat<?>> sourceRepeat = newChild.collectFirst(LogicalRepeat.class::isInstance);
            if (!sourceRepeat.isPresent()) {
                throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                        "IVM aggregate source repeat is missing after normalize");
            }
            newAgg = newAgg.withSourceRepeat(sourceRepeat.get());
        }

        // Build wrapping Project that computes row-id and exposes all slots
        // Output order: [row_id, original visible outputs, hidden state outputs]
        // groupByExprs are already Slots after NormalizeAggregate
        Expression rowIdExpr = IvmUtil.buildRowIdHash(groupByExprs);
        Alias rowIdAlias = new Alias(rowIdExpr, Column.IVM_ROW_ID_COL);

        // Add agg-level row-id to IvmRewriteResult (child entries are kept for strategy lookup)
        rewriteResult.addRowId(rowIdAlias.toSlot(), !scalarAgg);

        // Derived hidden state is computed here, above the aggregate, because it is a projection of
        // another state column rather than an aggregate of its own (MIN/MAX's bound column).
        List<NamedExpression> derivedHiddenOutputs = new ArrayList<>();
        for (IvmAggTargetSpec spec : aggTargetSpecs) {
            derivedHiddenOutputs.addAll(spec.getDerivedStateOutputs());
        }

        // Aggregate outputs computed only to derive another state column (K <= 1's COUNT_AT_MIN/MAX)
        // stay in the aggregate but are not projected, so they never become MV columns.
        Set<String> internalAggOutputNames = new HashSet<>();
        for (IvmAggTargetSpec spec : aggTargetSpecs) {
            internalAggOutputNames.addAll(spec.getInternalAggregateOutputNames());
        }

        // Project output: row_id first, then all Aggregate output slots (original + hidden),
        // then the derived hidden states.
        ImmutableList.Builder<NamedExpression> projectOutputs = ImmutableList.builder();
        projectOutputs.add(rowIdAlias);
        for (NamedExpression aggOutput : newAgg.getOutputExpressions()) {
            if (!internalAggOutputNames.contains(aggOutput.getName())) {
                projectOutputs.add(aggOutput.toSlot());
            }
        }
        projectOutputs.addAll(derivedHiddenOutputs);

        // Resolve IvmAggTarget slots from the new Aggregate output and the derived project outputs
        List<Slot> newAggSlots = new ArrayList<>(newAgg.getOutput());
        for (NamedExpression derivedOutput : derivedHiddenOutputs) {
            newAggSlots.add(derivedOutput.toSlot());
        }
        // groupCountSlot is at origOutputs.size() (first hidden output after original outputs)
        Slot groupCountSlot = newAggSlots.get(origOutputs.size());
        List<IvmAggTarget> resolvedTargets = resolveAggTargetSlots(aggTargets, newAggSlots);

        // After NormalizeAggregate, group-by exprs are all Slots; cast directly
        List<Slot> resolvedGroupKeys = groupByExprs.stream()
                .map(expr -> (Slot) expr)
                .collect(ImmutableList.toImmutableList());

        IvmAggMeta aggMeta = new IvmAggMeta(scalarAgg, resolvedGroupKeys,
                groupCountSlot, resolvedTargets, internalAggOutputNames);
        rewriteResult.setAggMeta(aggMeta);

        LogicalProject<?> result = new LogicalProject<>(projectOutputs.build(), newAgg);
        if (useFullKeys) {
            identityKeysByNode.put(result, resolvedGroupKeys);
        }
        return result;
    }

    private List<NamedExpression> rewriteCountDistinctToBitmap(
            List<NamedExpression> outputExpressions, Plan child) {
        if (!isAppendOnlyInnerJoinPlan(child) || !child.anyMatch(LogicalOlapScan.class::isInstance)) {
            return outputExpressions;
        }
        List<NamedExpression> rewrittenOutputs = new ArrayList<>(outputExpressions);
        for (int i = 0; i < rewrittenOutputs.size(); i++) {
            NamedExpression outputExpression = rewrittenOutputs.get(i);
            if (!(outputExpression instanceof Alias)
                    || !(((Alias) outputExpression).child() instanceof Count)) {
                continue;
            }
            Count count = (Count) ((Alias) outputExpression).child();
            if (!count.isDistinct() || count.arity() != 1 || !(count.child(0) instanceof Slot)) {
                continue;
            }
            Slot countInput = (Slot) count.child(0);
            if (!countInput.getDataType().isIntegerLikeType()
                    || !hasNonNegativeFilter(child, countInput)) {
                continue;
            }
            Expression bitmapInput = new ToBitmap(
                    TypeCoercionUtils.castIfNotMatchType(countInput, BigIntType.INSTANCE));
            BitmapUnionCount bitmapUnionCount = new BitmapUnionCount(bitmapInput);
            rewrittenOutputs.set(i, ((Alias) outputExpression)
                    .withChildren(ImmutableList.of(bitmapUnionCount)));
        }
        return rewrittenOutputs;
    }

    private static boolean hasNonNegativeFilter(Plan plan, Slot slot) {
        return plan.anyMatch(node -> node instanceof LogicalFilter
                && ((LogicalFilter<?>) node).getConjuncts().stream()
                        .anyMatch(predicate -> isNonNegativePredicate(predicate, slot)));
    }

    private static boolean isNonNegativePredicate(Expression predicate, Slot slot) {
        if (!(predicate instanceof GreaterThanEqual)
                || !((GreaterThanEqual) predicate).left().equals(slot)
                || !(((GreaterThanEqual) predicate).right() instanceof IntegerLikeLiteral)) {
            return false;
        }
        return ((IntegerLikeLiteral) ((GreaterThanEqual) predicate).right()).getLongValue() == 0;
    }

    private void checkOuterJoinDeterministicRowId(JoinType joinType, boolean leftDet, boolean rightDet) {
        if (isNullSideOnLeft(joinType) && !rightDet) {
            throwNonDeterministicOuterJoinRowId("right", "left");
        }
        if (isNullSideOnRight(joinType) && !leftDet) {
            throwNonDeterministicOuterJoinRowId("left", "right");
        }
    }

    private void throwNonDeterministicOuterJoinRowId(String requiredSide, String nullSide) {
        throw new IvmException(IvmFailureReason.NON_DETERMINISTIC_ROW_ID,
                "IVM OUTER JOIN requires deterministic row_id on retained side (" + requiredSide
                        + " side) because " + nullSide + " side may be filled as NULL");
    }

    private boolean isNullSideOnLeft(JoinType joinType) {
        return joinType == JoinType.RIGHT_OUTER_JOIN || joinType == JoinType.FULL_OUTER_JOIN;
    }

    private boolean isNullSideOnRight(JoinType joinType) {
        return joinType == JoinType.LEFT_OUTER_JOIN || joinType == JoinType.FULL_OUTER_JOIN;
    }

    /**
     * Resolves placeholder IvmAggTarget slots to actual slots from the rebuilt Aggregate output.
     * Matching prefers ExprId so distinct aggregates sharing the same raw SQL label stay separate,
     * falling back to column name when an ExprId is not present.
     */
    private List<IvmAggTarget> resolveAggTargetSlots(List<IvmAggTarget> placeholderTargets,
            List<Slot> newAggSlots) {
        Map<ExprId, Slot> slotByExprId = new HashMap<>();
        Map<String, Slot> slotByName = new LinkedHashMap<>();
        for (Slot slot : newAggSlots) {
            slotByExprId.put(slot.getExprId(), slot);
            slotByName.put(slot.getName(), slot);
        }

        List<IvmAggTarget> resolved = new ArrayList<>();
        for (IvmAggTarget target : placeholderTargets) {
            // Resolve visible slot by ExprId first so two distinct aggregates with the same raw label
            // (e.g. unnamed SUM(1) and explicit SUM(2) AS 'SUM(1)') do not collapse onto one slot.
            Slot resolvedVisible = slotByExprId.get(target.getVisibleSlot().getExprId());
            if (resolvedVisible == null) {
                resolvedVisible = slotByName.get(target.getVisibleSlot().getName());
            }
            if (resolvedVisible == null) {
                throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                        "IVM: failed to resolve visible slot '"
                        + target.getVisibleSlot().getName() + "' from rebuilt aggregate output");
            }

            // Resolve hidden state slots
            ImmutableMap.Builder<IvmAggStateKey, Slot> resolvedHidden = ImmutableMap.builder();
            for (Map.Entry<IvmAggStateKey, Slot> entry : target.getHiddenStateSlots().entrySet()) {
                Slot resolvedSlot = slotByExprId.get(entry.getValue().getExprId());
                if (resolvedSlot == null) {
                    resolvedSlot = slotByName.get(entry.getValue().getName());
                }
                if (resolvedSlot == null) {
                    throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                            "IVM: failed to resolve hidden state slot '"
                            + entry.getValue().getName() + "' from rebuilt aggregate output");
                }
                resolvedHidden.put(entry.getKey(), resolvedSlot);
            }

            resolved.add(new IvmAggTarget(target.getOrdinal(), target.getFunctionKind(),
                    resolvedVisible, resolvedHidden.build(), target.getValueStateSlot(),
                    target.visibleColumnNameIsGenerated(), target.getExprArgs(),
                    target.getMinMaxTopK()));
        }
        return resolved;
    }

    // whitelisted: result sink — recurse into child, then prepend row-id to output exprs
    @Override
    public Plan visitLogicalResultSink(LogicalResultSink<? extends Plan> sink, NormalizeContext context) {
        List<NamedExpression> sinkOutputs = IvmNormalizeCommonChecker.alignResultSinkOutputsWithMtmv(
                ivmRewriteContext.getMtmv(), sink.getOutputExprs());
        IvmNormalizeCommonChecker.checkResultSinkOutputNames(sinkOutputs);
        Plan newChild = sink.child().accept(this, context);
        List<NamedExpression> baseOutputs = materializeDroppedAggState(
                rewriteOutputsWithIvmHiddenColumns(newChild, sinkOutputs, context.isFirstNonSink));

        List<Slot> childKeys = useFullKeys ? identityKeysByNode.get(newChild) : null;
        List<Slot> sinkKeys = new ArrayList<>();
        List<NamedExpression> finalOutputs = new ArrayList<>(baseOutputs);
        if (childKeys != null && !childKeys.isEmpty()) {
            for (Slot keySlot : childKeys) {
                String keyName = keySlot.getName();
                if (IvmUtil.isIvmHiddenColumn(keyName)) {
                    sinkKeys.add(keySlot);
                } else {
                    NamedExpression projected = findProjectedKey(finalOutputs, keySlot);
                    if (projected != null) {
                        if (!projected.getExprId().equals(keySlot.getExprId())) {
                            rewriteResult.recordIdentityKeyOrigin(projected.getExprId(), keySlot.getExprId());
                        }
                        sinkKeys.add(projected.toSlot());
                    } else {
                        Alias hiddenAlias = materializeHiddenKey(keySlot);
                        finalOutputs.add(hiddenAlias);
                        sinkKeys.add(hiddenAlias.toSlot());
                    }
                }
            }
        }

        Plan result;
        if (newChild == sink.child() && finalOutputs.equals(sink.getOutputExprs())) {
            result = sink;
        } else {
            result = sink.withOutputExprs(finalOutputs).withChildren(ImmutableList.of(newChild));
        }
        if (useFullKeys) {
            rewriteResult.setIdentityKeySlots(sinkKeys);
        }
        return result;
    }

    @Override
    public Plan visitLogicalOlapTableSink(LogicalOlapTableSink<? extends Plan> sink,
            NormalizeContext context) {
        Plan newChild = sink.child().accept(this, context);
        Plan result;
        if (newChild == sink.child()) {
            result = sink;
        } else {
            result = sink.withChildAndUpdateOutput(newChild, sink.getPartitionExprList(),
                    sink.getSyncMvWhereClauses(), sink.getTargetTableSlots());
        }
        if (useFullKeys) {
            List<Slot> childKeys = identityKeysByNode.get(newChild);
            identityKeysByNode.put(result, childKeys);
            // Incremental/full refresh plans root at an olap table sink (no ResultSink above),
            // so the identity keys must be published here for the agg apply join.
            rewriteResult.setIdentityKeySlots(childKeys);
        }
        return result;
    }

    /**
     * Rewrites output expressions to include IVM hidden columns from the child.
     * Output order: [row_id, original visible outputs, other hidden cols (count, per-agg states)].
     */
    private List<NamedExpression> rewriteOutputsWithIvmHiddenColumns(
            Plan normalizedChild, List<NamedExpression> outputs, boolean requireRowId) {
        Map<String, Slot> ivmHiddenSlotsByName = collectIvmHiddenSlots(normalizedChild);
        if (!ivmHiddenSlotsByName.containsKey(Column.IVM_ROW_ID_COL)) {
            if (!requireRowId && outputs.stream().noneMatch(output -> IvmUtil.isIvmHiddenColumn(output.getName()))) {
                return outputs;
            }
            throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                    "IVM normalization error: child plan has no row-id slot after normalization");
        }

        // Separate row-id from other hidden slots
        Slot rowIdSlot = ivmHiddenSlotsByName.get(Column.IVM_ROW_ID_COL);
        Map<String, Slot> otherHiddenSlots = new LinkedHashMap<>(ivmHiddenSlotsByName);
        otherHiddenSlots.remove(Column.IVM_ROW_ID_COL);

        ImmutableList.Builder<NamedExpression> rewrittenOutputs = ImmutableList.builder();
        if (outputs.stream().noneMatch(o -> IvmUtil.isIvmHiddenColumn(o.getName()))) {
            // No hidden outputs in original list: prepend row_id, then originals, then other hidden
            rewrittenOutputs.add(rowIdSlot);
            rewrittenOutputs.addAll(outputs);
            rewrittenOutputs.addAll(otherHiddenSlots.values());
            return rewrittenOutputs.build();
        }

        // Outputs already contain some hidden columns (e.g. BindSink placeholders).
        // Replace hidden outputs in-place to retain positions and ExprIds.
        for (NamedExpression output : outputs) {
            if (IvmUtil.isIvmHiddenColumn(output.getName())) {
                rewrittenOutputs.add(rewriteIvmHiddenOutput(output, ivmHiddenSlotsByName));
            } else {
                rewrittenOutputs.add(output);
            }
        }
        // Append any new hidden slots from child that weren't in the original outputs
        for (Map.Entry<String, Slot> entry : ivmHiddenSlotsByName.entrySet()) {
            String name = entry.getKey();
            if (outputs.stream().noneMatch(o -> name.equals(o.getName()))) {
                rewrittenOutputs.add(entry.getValue());
            }
        }
        return rewrittenOutputs.build();
    }

    private Map<String, Slot> collectIvmHiddenSlots(Plan normalizedChild) {
        return normalizedChild.getOutput().stream()
                .filter(slot -> IvmUtil.isIvmHiddenColumn(slot.getName()))
                .collect(Collectors.toMap(Slot::getName, slot -> slot, (left, right) -> left, LinkedHashMap::new));
    }

    /**
     * Materializes the aggregate state columns this layer drops, so an incremental refresh can still
     * read the old aggregate state from the MV.
     *
     * <p>Every state slot the apply stage reads must be a persisted MV column, because apply resolves
     * the old state by column name from the MV physical table. Hidden state columns are hidden-named
     * and therefore propagate through every layer, but the aggregate functions whose own value is
     * their mergeable state (SUM, COUNT(expr), MIN/MAX, COLLECT_LIST/ARRAY_AGG, BITMAP_UNION) keep
     * that state in their visible column, which disappears as soon as an upper layer consumes it
     * inside an expression without projecting it, as in {@code SELECT SUM(v) * 100}. Such a slot is
     * materialized here as a bare pass-through hidden alias, and every target reading it is rebound
     * to that alias.
     *
     * <p>Rebinding matters as much as materializing: the column pool lets a target reuse a visible
     * aggregate column as its own hidden state (AVG reusing a visible SUM column), so a reusing target
     * must follow the column's owner onto the materialized carrier instead of reading a column that no
     * longer reaches the MV.
     *
     * <p>The materialized name is the name the delta sub-plan already generates for that state
     * ({@link IvmUtil#ivmAggHiddenColumnName}, keyed by the owning target's ordinal and kind), so delta
     * aggregate outputs and delta slot lookups are unaffected and both sides of the merge agree on the
     * column name. A slot an earlier layer already materialized, or that another target already
     * materialized for the same aggregate state, is reused instead of materializing a duplicate.
     */
    private List<NamedExpression> materializeDroppedAggState(List<NamedExpression> outputs) {
        IvmAggMeta aggMeta = rewriteResult.getAggMeta();
        if (aggMeta == null) {
            // Below the aggregate no target is known yet, so no aggregate state can be dropped here.
            return outputs;
        }
        List<NamedExpression> extendedOutputs = new ArrayList<>(outputs);
        List<IvmAggTarget> reboundTargets = new ArrayList<>(aggMeta.getAggTargets().size());
        boolean rebound = false;
        // While the layout is being created there is no MV yet (CREATE MATERIALIZED VIEW keeps only its
        // name), so normalize decides the layout itself; a refresh is bound by the MV's own schema.
        MTMV mtmv = ivmRewriteContext.getMtmv();
        for (IvmAggTarget target : aggMeta.getAggTargets()) {
            Slot valueStateSlot = valueStateSlotFor(target, mtmv, extendedOutputs, aggMeta);
            ImmutableMap.Builder<IvmAggStateKey, Slot> hiddenStateSlots = ImmutableMap.builder();
            for (Map.Entry<IvmAggStateKey, Slot> hiddenStateSlot : target.getHiddenStateSlots().entrySet()) {
                hiddenStateSlots.put(hiddenStateSlot.getKey(),
                        materializeAggStateSlot(extendedOutputs, hiddenStateSlot.getValue(), aggMeta));
            }
            IvmAggTarget reboundTarget = target.withStateSlots(valueStateSlot, hiddenStateSlots.build());
            rebound |= reboundTarget != target;
            reboundTargets.add(reboundTarget);
        }
        if (rebound) {
            // Keep the rebinding visible to the layers above: a layer that passes a state column through
            // under a different slot (the refresh sink rebinds the normalized hidden columns to the MV's
            // own slots) changes which slot carries the state without adding any column.
            rewriteResult.setAggMeta(aggMeta.withAggTargets(reboundTargets));
        }
        return extendedOutputs;
    }

    /**
     * Returns the slot this target's own value state is read from, materializing a carrier column when the
     * state needs a column the layout does not have yet.
     *
     * <p>When {@code mtmv} is null the layout is being created (CREATE MATERIALIZED VIEW knows only its
     * name): the state is the visible aggregate column when that column survives into the MV, and a
     * materialized carrier otherwise. On a refresh {@code mtmv} exists and its schema owns the layout: the
     * state is the carrier only when the MV really has that column, and otherwise the MV's visible column
     * carries it. That keeps the refresh path independent of the binder's insert projects, which rename a
     * state column locally and rebuild it as the MV column under its own name, so a user column that
     * happens to be named like the aggregate's generated alias never becomes the state.
     */
    private Slot valueStateSlotFor(IvmAggTarget target, MTMV mtmv, List<NamedExpression> outputs,
            IvmAggMeta aggMeta) {
        if (!aggFunctionRegistry.visibleColumnHoldsValueState(target)) {
            // AVG, BITMAP_UNION_COUNT and COUNT(*) merge hidden state or the group count instead.
            return target.getValueStateSlot();
        }
        // The column currently carrying this target's value: the carrier materialized by a lower layer if
        // there is one, otherwise the visible column the aggregate still produces.
        Slot stateSlot = target.getValueStateSlot() != null
                ? target.getValueStateSlot() : target.getVisibleSlot();
        if (mtmv == null) {
            // Otherwise the projection decides: the state keeps the column the plan projects it as (the
            // aggregate output itself or a rename of it), and a state the projection drops gets a carrier.
            return materializeAggStateSlot(outputs, stateSlot, aggMeta);
        }
        String carrierName = IvmUtil.ivmAggHiddenColumnName(target.getOrdinal(),
                target.getFunctionKind().name());
        if (mtmv.getColumn(carrierName) != null) {
            return materializeAggStateSlot(outputs, stateSlot, aggMeta);
        }
        // Without a carrier the MV keeps the state in the column the plan projected it as. That name is
        // only usable when the MV really has it: the binder renames a state column to the MV's own column
        // name for an unnamed aggregate (COUNT(*) becomes __count_0), while for a clamped key column it
        // renames the state to a project-local name and rebuilds the MV column by coercion, in which case
        // the MV's visible column carries the state.
        NamedExpression projected = findProjectedKey(outputs, stateSlot);
        if (projected == null) {
            projected = findProjectedStateThroughCast(outputs, stateSlot);
        }
        if (projected != null) {
            return projected.toSlot();
        }
        return target.getValueStateSlot();
    }

    private NamedExpression findProjectedStateThroughCast(List<NamedExpression> outputs, Slot stateSlot) {
        for (NamedExpression output : outputs) {
            if (output instanceof Alias) {
                Expression unwrapped = unwrapCasts(((Alias) output).child());
                if (unwrapped.equals(stateSlot)) {
                    return output;
                }
            }
        }
        return null;
    }

    private static Expression unwrapCasts(Expression expr) {
        Expression current = expr;
        while (current instanceof Cast) {
            current = ((Cast) current).child();
        }
        return current;
    }

    /**
     * Returns the slot that carries {@code stateSlot} above this layer, appending a hidden pass-through
     * alias when this layer drops it.
     *
     * <p>A layer keeps the state alive when it projects the state slot itself or a pure rename of it, which
     * is how the refresh sink maps the normalized hidden columns onto the MV's own slots. Only when the
     * state slot is really gone from the layer's output does it need a carrier.
     */
    private Slot materializeAggStateSlot(List<NamedExpression> outputs, Slot stateSlot, IvmAggMeta aggMeta) {
        NamedExpression projected = findProjectedKey(outputs, stateSlot);
        if (projected != null) {
            // The projecting output's own slot is what carries the value: the column itself, a column it
            // projects through, or a carrier another target needed for this same state.
            return projected.toSlot();
        }
        // When rewriteIvmHiddenOutput wraps a hidden carrier in a Cast (e.g., legacy ARRAY<DATE> ->
        // stored ARRAY<DATEV2> on COMPLETE rebuild), findProjectedKey misses the Cast alias; reuse
        // findProjectedStateThroughCast before materializing another carrier.
        if (IvmUtil.isIvmHiddenColumn(stateSlot.getName())) {
            projected = findProjectedStateThroughCast(outputs, stateSlot);
            if (projected != null) {
                return projected.toSlot();
            }
        }
        return materializeStateCarrier(outputs, stateSlot, aggMeta);
    }

    /**
     * Appends a hidden carrier column for {@code stateSlot} and returns its slot.
     *
     * <p>The carrier is named after the owning target's ordinal and kind, which is the name the delta
     * sub-plan already generates for the same state, so no delta-side lookup changes.
     */
    private Slot materializeStateCarrier(List<NamedExpression> outputs, Slot stateSlot, IvmAggMeta aggMeta) {
        IvmAggTarget owner = aggTargetOwningVisibleSlot(stateSlot, aggMeta);
        Alias carrier = new Alias(stateSlot,
                IvmUtil.ivmAggHiddenColumnName(owner.getOrdinal(), owner.getFunctionKind().name()));
        outputs.add(carrier);
        return carrier.toSlot();
    }

    /**
     * Finds the target whose visible column is {@code stateSlot}. That target owns the state column's
     * name: the carrier is named after its ordinal and kind so the name matches the delta sub-plan's
     * name for the same aggregate state.
     */
    private IvmAggTarget aggTargetOwningVisibleSlot(Slot stateSlot, IvmAggMeta aggMeta) {
        for (IvmAggTarget target : aggMeta.getAggTargets()) {
            if (target.getVisibleSlot().getExprId().equals(stateSlot.getExprId())) {
                return target;
            }
        }
        throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                "IVM normalization error: aggregate state column '" + stateSlot.getName()
                        + "' is dropped by an upper projection but no visible aggregate output owns it");
    }

    /**
     * Checks that every aggregate state slot the apply stage reads survived normalization into the MV
     * schema.
     *
     * <p>Apply reads the old state by column name from the MV physical table, so a state column missing
     * from the normalized output would surface only much later, as a PLAN_REWRITE_FAILED during the
     * first incremental refresh of an otherwise accepted MV. Failing here instead keeps the failure
     * attached to the statement that produced the layout: CREATE MATERIALIZED VIEW, or a refresh
     * re-normalizing the same query SQL.
     */
    private void validateAggStateColumnsPersisted(Plan normalizedPlan) {
        IvmAggMeta aggMeta = rewriteResult.getAggMeta();
        if (aggMeta == null) {
            return;
        }
        // The layout is only defined where the view is created or where an incremental refresh reads the
        // old state, and those are the two places this check runs: at CREATE it reports early that the
        // layout being defined cannot be maintained incrementally, and on an incremental refresh it
        // reports the state a merge would read. NORMALIZE and partition rebuilds re-analyze the layout of an
        // existing view, where a state column can be absent for reasons this check cannot judge -- the
        // view then still completes a full refresh, which is how such a layout is rebuilt.
        if (!ivmRewriteContext.isCreate() && !ivmRewriteContext.isIncrementalRefresh()) {
            return;
        }
        Set<String> persistedColumns = normalizedPlan.getOutput().stream()
                .map(Slot::getName)
                .collect(Collectors.toCollection(() -> new TreeSet<>(String.CASE_INSENSITIVE_ORDER)));
        List<Slot> requiredStateSlots = new ArrayList<>();
        requiredStateSlots.add(aggMeta.getGroupCountSlot());
        for (IvmAggTarget target : aggMeta.getAggTargets()) {
            if (aggFunctionRegistry.visibleColumnHoldsValueState(target)) {
                requiredStateSlots.add(target.getValueStateSlot() != null
                        ? target.getValueStateSlot() : target.getVisibleSlot());
            }
            requiredStateSlots.addAll(target.getHiddenStateSlots().values());
        }
        MTMV mtmv = ivmRewriteContext.getMtmv();
        for (Slot stateSlot : requiredStateSlots) {
            if (!persistedColumns.contains(stateSlot.getName())
                    || (mtmv != null && mtmv.getColumn(stateSlot.getName()) == null)) {
                throw new IvmException(IvmFailureReason.PLAN_REWRITE_FAILED,
                        "IVM normalization error: aggregate state column '" + stateSlot.getName()
                                + "' is missing from the normalized MV output, so incremental refresh"
                                + " could not read the old aggregate state");
            }
        }
    }

    private NamedExpression rewriteIvmHiddenOutput(NamedExpression output, Map<String, Slot> ivmHiddenSlotsByName) {
        Slot ivmHiddenSlot = ivmHiddenSlotsByName.get(output.getName());
        if (ivmHiddenSlot == null) {
            throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                    "IVM normalization error: child plan has no hidden slot named "
                    + output.getName() + " after normalization");
        }
        if (output instanceof Slot) {
            return ivmHiddenSlot;
        }
        if (output instanceof Alias) {
            Alias alias = (Alias) output;
            rewriteResult.recordIdentityKeyOrigin(alias.getExprId(), ivmHiddenSlot.getExprId());
            Expression coerced = TypeCoercionUtils.castIfNotSameType(ivmHiddenSlot, alias.getDataType());
            return new Alias(alias.getExprId(), ImmutableList.of(coerced), alias.getName(),
                alias.getQualifier(), alias.isNameFromChild());
        }
        throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                "IVM normalization error: unsupported hidden output expression: "
                + output.getClass().getSimpleName());
    }

    /**
     * Scan-level row-id computation result: the row-id expression, the remaining identity key
     * slots (the base table's key columns excluding the IVM row-id column), and whether the
     * row-id is deterministic.
     *
     * <p>When the scanned table is itself an IVM MV, {@code baseTableRowId} holds its own row-id
     * key slot so a downstream join can carry it (renamed) into the join's unique keys for
     * hash-collision protection.
     */
    final class ScanRowId {
        final Expression mergedRowIdExpr;
        final Optional<Slot> baseTableRowId;
        final List<Slot> remainKeys;
        final boolean deterministic;

        ScanRowId(Expression mergedRowIdExpr, List<Slot> remainKeys, boolean deterministic,
                Optional<Slot> baseTableRowId) {
            this.mergedRowIdExpr = mergedRowIdExpr;
            this.baseTableRowId = baseTableRowId;
            this.remainKeys = remainKeys;
            this.deterministic = deterministic;
        }
    }

    /**
     * Computes the scan-level IVM row-id expression, the remaining identity key slots, and
     * whether the row-id is deterministic:
     * - UNIQUE_KEYS (MOW or excluded): (row-id over the uk slots, uk slots minus row-id, true)
     * - DUP_KEYS with changelog: (row-id over the row lsn column, [row lsn slot], true).
     *   The row lsn slot is the identity key, exactly like a UNIQUE table's key columns.
     * - DUP_KEYS without changelog: (uuid_numeric(), empty, false) — legacy fallback;
     *   validateChangelogEnabled rejects such tables unless they are excluded trigger tables.
     * - Excluded AGG_KEYS: (row-id over the agg-key slots, agg-key slots, true)
     * - Other key types: throws IvmException
     *
     * <p>When the base table's only key column is the IVM row-id itself (an IVM MV created
     * without ivm_use_full_keys), {@link IvmUtil#buildRowIdHash} passes the stored row-id
     * through directly (a single eligible key is not hashed). The remaining identity keys
     * exclude the row-id column, so cascading MVs never accumulate ancestor row-id columns in
     * their unique keys.
     */
    private ScanRowId computeScanRowIdAndKeys(OlapTable table, LogicalOlapScan scan) {
        KeysType keysType = table.getKeysType();
        boolean isExcluded = IvmUtil.isExcludedTriggerTable(excludedTriggerTables, scan);
        Set<String> keyColNames;
        if (keysType == KeysType.UNIQUE_KEYS) {
            if (!table.getEnableUniqueKeyMergeOnWrite() && !isExcluded) {
                throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                        "INCREMENTAL materialized view requires UNIQUE_KEYS base tables "
                                + "to enable Merge-On-Write. Table '"
                                + table.getName() + "' has MOW disabled."
                                + " If this table does not participate in incremental refresh, "
                                + "add it to 'excluded_trigger_tables'.");
            }
            keyColNames = baseSchemaKeyColNames(table);
        } else if (keysType == KeysType.DUP_KEYS) {
            if (!table.hasChangelog()) {
                // A DUP table without changelog has no __DORIS_ROW_LSN_COL__ column.
                // Keep the legacy non-deterministic uuid row-id; validateChangelogEnabled
                // rejects such tables right after this.
                return new ScanRowId(new UuidNumeric(), ImmutableList.of(), false, Optional.empty());
            }
            // DUP_KEYS with changelog always carries __DORIS_ROW_LSN_COL__ at create time
            // (changelog is not yet released, so no legacy table lacks it). The row lsn is the
            // stable per-row identity of a detail table, equivalent to a UNIQUE table's key
            // columns, and flows through the same deterministic row-id construction.
            keyColNames = ImmutableSet.of(Column.ROW_LSN_COL);
        } else if (keysType == KeysType.AGG_KEYS && isExcluded) {
            keyColNames = baseSchemaKeyColNames(table);
        } else {
            throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                    "INCREMENTAL materialized view requires base tables to be "
                            + "UNIQUE_KEYS with Merge-On-Write or DUP_KEYS. Table '"
                            + table.getName() + "' is " + keysType
                            + ". If this table does not participate in incremental refresh, "
                            + "add it to 'excluded_trigger_tables'.");
        }
        return buildDeterministicScanRowIdAndKeys(table, scan, keyColNames);
    }

    private Set<String> baseSchemaKeyColNames(OlapTable table) {
        // Use full schema because MTMV key columns (row-id) are hidden.
        return table.getBaseSchema(true).stream()
                .filter(Column::isKey)
                .map(Column::getName)
                .collect(Collectors.toSet());
    }

    private ScanRowId buildDeterministicScanRowIdAndKeys(
            OlapTable table, LogicalOlapScan scan, Set<String> keyColNames) {
        List<Slot> keySlots = new ArrayList<>();
        List<Slot> remainKeys = new ArrayList<>();
        Optional<Slot> baseTableRowId = Optional.empty();
        for (Slot slot : scan.getOutput()) {
            if (!keyColNames.contains(slot.getName())) {
                continue;
            }
            keySlots.add(slot);
            if (Column.IVM_ROW_ID_COL.equalsIgnoreCase(slot.getName())) {
                // When the scanned table is itself an IVM MV, its own row-id key column is kept
                // as the base-table row-id identity key so that a downstream join can carry it
                // (renamed) into its unique keys for join hash-collision protection.
                baseTableRowId = Optional.of(slot);
            } else {
                remainKeys.add(slot);
            }
        }
        if (keySlots.isEmpty()) {
            throw new IvmException(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED,
                    "IVM: no key columns found for "
                    + table.getKeysType() + " table: " + table.getName());
        }
        Expression mergedRowIdExpr = IvmUtil.buildRowIdHash(keySlots);
        return new ScanRowId(mergedRowIdExpr, remainKeys, true, baseTableRowId);
    }

}
