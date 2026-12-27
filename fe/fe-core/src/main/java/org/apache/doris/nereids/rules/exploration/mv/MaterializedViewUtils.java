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

package org.apache.doris.nereids.rules.exploration.mv;

import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.MatchPredicate;
import org.apache.doris.analysis.SearchDslParser;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.PlannerHook;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.memo.StructInfoMap;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.analysis.BindRelation;
import org.apache.doris.nereids.rules.exploration.mv.PartitionIncrementMaintainer.PartitionIncrementCheckContext;
import org.apache.doris.nereids.rules.exploration.mv.PartitionIncrementMaintainer.PartitionIncrementChecker;
import org.apache.doris.nereids.rules.exploration.mv.RelatedTableInfo.RelatedTableColumnInfo;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.rules.rewrite.QueryPartitionCollector;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DateTrunc;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NonNullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Search;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PreAggStatus;
import org.apache.doris.nereids.trees.plans.algebra.Sink;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRelation;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanVisitor;
import org.apache.doris.nereids.trees.plans.visitor.NondeterministicFunctionCollector;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * The common util for materialized view
 */
public class MaterializedViewUtils {
    private static final int MAX_OPTION_CHOICES = 128;

    /**
     * Get related base table info which materialized view plan column reference,
     * input param plan should be rewritten plan that sub query should be eliminated
     *
     * @param materializedViewPlan this should be rewritten or analyzed plan, should not be physical plan.
     * @param column ref column name.
     */
    @Deprecated
    public static RelatedTableInfo getRelatedTableInfo(String column, String timeUnit,
            Plan materializedViewPlan, CascadesContext cascadesContext) {
        List<Slot> outputExpressions = materializedViewPlan.getOutput();
        NamedExpression columnExpr = null;
        // get column slot
        for (Slot outputSlot : outputExpressions) {
            if (outputSlot.getName().equalsIgnoreCase(column)) {
                columnExpr = outputSlot;
                break;
            }
        }
        if (columnExpr == null) {
            return RelatedTableInfo.failWith("partition column can not find from sql select column");
        }
        materializedViewPlan = PartitionIncrementMaintainer.removeSink(materializedViewPlan);
        Expression dateTrunc = null;
        if (timeUnit != null) {
            dateTrunc = new DateTrunc(columnExpr, new VarcharLiteral(timeUnit));
            columnExpr = new Alias(dateTrunc);
            materializedViewPlan = new LogicalProject<>(ImmutableList.of(columnExpr), materializedViewPlan);
        }
        // Check sql pattern
        Map<CTEId, Plan> producerCteIdToPlanMap = collectProducerCtePlans(materializedViewPlan);
        PartitionIncrementCheckContext checkContext = new PartitionIncrementCheckContext(
                columnExpr, dateTrunc, producerCteIdToPlanMap, materializedViewPlan, cascadesContext);
        checkContext.getPartitionAndRefExpressionMap().put(columnExpr,
                RelatedTableColumnInfo.of(columnExpr, null, true, false));
        materializedViewPlan.accept(PartitionIncrementChecker.INSTANCE, checkContext);
        List<RelatedTableColumnInfo> checkedTableColumnInfos =
                PartitionIncrementMaintainer.getRelatedTableColumnInfosWithCheck(checkContext, tableColumnInfo ->
                        tableColumnInfo.isOriginalPartition() && tableColumnInfo.isFromTablePartitionColumn());
        if (checkedTableColumnInfos == null) {
            return RelatedTableInfo.failWith("multi partition column data types are different");
        }
        if (checkContext.isFailFast()) {
            return RelatedTableInfo.failWith("partition column is not in group by or window partition by, "
                    + checkContext.getFailReasons());
        }
        if (!checkedTableColumnInfos.isEmpty()) {
            return RelatedTableInfo.successWith(checkedTableColumnInfos);
        }
        return RelatedTableInfo.failWith(String.format("can't not find valid partition track column, because %s",
                String.join(",", checkContext.getFailReasons())));
    }

    /**
     * Get related base table info which materialized view plan column reference,
     * input param plan should be rewritten plan that sub query should be eliminated
     *
     * @param materializedViewPlan this should be rewritten or analyzed plan, should not be physical plan.
     * @param column ref column name.
     */
    public static RelatedTableInfo getRelatedTableInfos(String column, String timeUnit,
            Plan materializedViewPlan, CascadesContext cascadesContext) {
        List<Slot> outputExpressions = materializedViewPlan.getOutput();
        NamedExpression columnExpr = null;
        // get column slot
        for (Slot outputSlot : outputExpressions) {
            if (outputSlot.getName().equalsIgnoreCase(column)) {
                columnExpr = outputSlot;
                break;
            }
        }
        if (columnExpr == null) {
            return RelatedTableInfo.failWith("partition column can not find from sql select column");
        }
        materializedViewPlan = PartitionIncrementMaintainer.removeSink(materializedViewPlan);
        Expression dateTrunc = null;
        if (timeUnit != null) {
            dateTrunc = new DateTrunc(columnExpr, new VarcharLiteral(timeUnit));
            columnExpr = new Alias(dateTrunc);
            materializedViewPlan = new LogicalProject<>(ImmutableList.of(columnExpr), materializedViewPlan);
        }
        // Check sql pattern
        Map<CTEId, Plan> producerCteIdToPlanMap = collectProducerCtePlans(materializedViewPlan);
        PartitionIncrementCheckContext checkContext = new PartitionIncrementCheckContext(
                columnExpr, dateTrunc, producerCteIdToPlanMap, materializedViewPlan, cascadesContext);
        checkContext.getPartitionAndRefExpressionMap().put(columnExpr,
                RelatedTableColumnInfo.of(columnExpr, null, true, false));
        materializedViewPlan.accept(PartitionIncrementChecker.INSTANCE, checkContext);
        if (!checkPartitionRefExpression(checkContext.getPartitionAndRefExpressionMap().values())) {
            return RelatedTableInfo.failWith(String.format(
                    "partition ref expressions is not consistent, partition ref expressions map is %s",
                    checkContext.getPartitionAndRefExpressionMap()));
        }
        List<RelatedTableColumnInfo> checkedTableColumnInfos =
                PartitionIncrementMaintainer.getRelatedTableColumnInfosWithCheck(checkContext,
                        RelatedTableColumnInfo::isFromTablePartitionColumn);
        if (checkedTableColumnInfos == null) {
            return RelatedTableInfo.failWith("multi partition column data types are different");
        }
        if (checkContext.isFailFast()) {
            return RelatedTableInfo.failWith("partition column is not in group by or window partition by, "
                    + checkContext.getFailReasons());
        }
        if (!checkedTableColumnInfos.isEmpty()) {
            return RelatedTableInfo.successWith(checkedTableColumnInfos);
        }
        return RelatedTableInfo.failWith(String.format("can't not find valid partition track column, because %s",
                String.join(",", checkContext.getFailReasons())));
    }

    private static Map<CTEId, Plan> collectProducerCtePlans(Plan plan) {
        Map<CTEId, Plan> collectProducerCtePlans = new HashMap<>();
        plan.accept(new DefaultPlanVisitor<Void, Map<CTEId, Plan>>() {
            @Override
            public Void visitLogicalCTEProducer(LogicalCTEProducer<? extends Plan> cteProducer,
                    Map<CTEId, Plan> context) {
                context.put(cteProducer.getCteId(), cteProducer);
                return super.visitLogicalCTEProducer(cteProducer, context);
            }
        }, collectProducerCtePlans);
        return collectProducerCtePlans;
    }

    /**
     * Check the partition expression date_trunc num is valid or not
     */
    private static boolean checkPartitionRefExpression(Collection<RelatedTableColumnInfo> refExpressions) {
        for (RelatedTableColumnInfo tableColumnInfo : refExpressions) {
            if (tableColumnInfo.getPartitionExpression().isPresent()) {
                // If partition ref up expression is empty, return false directly
                List<DateTrunc> dateTruncs =
                        tableColumnInfo.getPartitionExpression().get().collectToList(DateTrunc.class::isInstance);
                if (dateTruncs.size() > 1) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * This method check the select query plan is contain the stmt as following or not
     * <p>
     * SELECT
     * [hint_statement, ...]
     * [ALL | DISTINCT | DISTINCTROW | ALL EXCEPT ( col_name1 [, col_name2, col_name3, ...] )]
     * select_expr [, select_expr ...]
     * [FROM table_references
     * [PARTITION partition_list]
     * [TABLET tabletid_list]
     * [TABLESAMPLE sample_value [ROWS | PERCENT]
     * [REPEATABLE pos_seek]]
     * [WHERE where_condition]
     * [GROUP BY [GROUPING SETS | ROLLUP | CUBE] {col_name | expr | position}]
     * [HAVING where_condition]
     * [ORDER BY {col_name | expr | position}
     * [ASC | DESC], ...]
     * [LIMIT {[offset,] row_count | row_count OFFSET offset}]
     * [INTO OUTFILE 'file_name']
     * <p>
     * if analyzedPlan contains the stmt as following:
     * [PARTITION partition_list]
     * [TABLET tabletid_list] or
     * [TABLESAMPLE sample_value [ROWS | PERCENT]
     * *         [REPEATABLE pos_seek]]
     * this method will return true.
     */
    public static boolean containTableQueryOperator(Plan analyzedPlan) {
        return analyzedPlan.accept(TableQueryOperatorChecker.INSTANCE, null);
    }

    /**
     * Transform to common table id, this is used by get query struct info, maybe little err when same table occur
     * more than once, this is not a problem because the process of query rewrite by mv would consider more
     */
    public static BitSet transformToCommonTableId(BitSet relationIdSet, Map<Integer, Integer> relationIdToTableIdMap) {
        BitSet transformedBitset = new BitSet();
        for (int i = relationIdSet.nextSetBit(0); i >= 0; i = relationIdSet.nextSetBit(i + 1)) {
            Integer commonTableId = relationIdToTableIdMap.get(i);
            if (commonTableId != null) {
                transformedBitset.set(commonTableId);
            }
        }
        return transformedBitset;
    }

    /**
     * Extract struct info from plan, support to get struct info from logical plan or plan in group.
     * @param plan maybe remove unnecessary plan node, and the logical output maybe wrong
     * @param originalPlan original plan, the output is right
     * @param cascadesContext the cascadesContext when extractStructInfo
     * @param targetTableIdSet the target relation id set which used to filter struct info,
     *                            empty means no struct info match
     */
    public static List<StructInfo> extractStructInfoFuzzy(Plan plan, Plan originalPlan,
                                                          CascadesContext cascadesContext, BitSet targetTableIdSet) {
        // If plan belong to some group, construct it with group struct info
        if (plan.getGroupExpression().isPresent()) {
            Group ownerGroup = plan.getGroupExpression().get().getOwnerGroup();
            StructInfoMap structInfoMap = ownerGroup.getStructInfoMap();
            // Refresh struct info in current level plan from top to bottom
            SessionVariable sessionVariable = cascadesContext.getConnectContext().getSessionVariable();
            int memoVersion = StructInfoMap.getMemoVersion(targetTableIdSet,
                    cascadesContext.getMemo().getRefreshVersion());
            structInfoMap.refresh(ownerGroup, cascadesContext, targetTableIdSet, new HashSet<>(),
                    sessionVariable.isEnableMaterializedViewNestRewrite(), memoVersion, true);
            structInfoMap.setRefreshVersion(targetTableIdSet, cascadesContext.getMemo().getRefreshVersion());
            Set<BitSet> queryTableIdSets = structInfoMap.getTableMaps(true);
            ImmutableList.Builder<StructInfo> structInfosBuilder = ImmutableList.builder();
            if (!queryTableIdSets.isEmpty()) {
                for (BitSet queryTableIdSet : queryTableIdSets) {
                    // compare relation id corresponding table id
                    if (!containsAll(targetTableIdSet, queryTableIdSet)) {
                        continue;
                    }
                    StructInfo structInfo = structInfoMap.getStructInfo(cascadesContext, queryTableIdSet, ownerGroup,
                            originalPlan, sessionVariable.isEnableMaterializedViewNestRewrite(), true);
                    if (structInfo != null) {
                        structInfosBuilder.add(structInfo);
                    }
                }
            }
            return structInfosBuilder.build();
        }
        // if plan doesn't belong to any group, construct it directly
        return ImmutableList.of(StructInfo.of(plan, originalPlan, cascadesContext));
    }

    /**
     * Generate scan plan for materialized view
     * if MaterializationContext is already rewritten by materialized view, then should generate in real time
     * when query rewrite, because one plan may hit the materialized view repeatedly and the mv scan output
     * should be different
     */
    public static Plan generateMvScanPlan(OlapTable table, long indexId,
            List<Long> partitionIds,
            PreAggStatus preAggStatus,
            CascadesContext cascadesContext) {
        LogicalOlapScan olapScan = new LogicalOlapScan(
                cascadesContext.getStatementContext().getNextRelationId(),
                table,
                ImmutableList.of(table.getQualifiedDbName()),
                ImmutableList.of(),
                partitionIds,
                indexId,
                preAggStatus,
                ImmutableList.of(),
                // this must be empty, or it will be used to sample
                ImmutableList.of(),
                Optional.empty(),
                ImmutableList.of());
        return BindRelation.addRowVisibilityFilters(olapScan, cascadesContext.getConnectContext(),
                olapScan.getTable());
    }

    /**
     * Optimize by rules, this support optimize by custom rules by define different rewriter according to different
     * rules, this method is only for materialized view rewrite
     */
    public static Plan rewriteByRules(
            CascadesContext cascadesContext, Function<CascadesContext, Plan> planRewriter,
            Plan rewrittenPlan, Plan originPlan, boolean mvRewrite) {
        return rewriteByRules(cascadesContext, planRewriter, rewrittenPlan, originPlan, mvRewrite, false);
    }

    /**
     * Optimize by rules, this support optimize by custom rules by define different rewriter according to different
     * rules, this method is only for materialized view rewrite
     */
    public static Plan rewriteByRules(
            CascadesContext cascadesContext, Function<CascadesContext, Plan> planRewriter,
            Plan rewrittenPlan, Plan originPlan, boolean mvRewrite, boolean materializedViewRewritePlanFragment) {
        if (originPlan == null || rewrittenPlan == null) {
            return null;
        }
        if (originPlan.getOutputSet().size() != rewrittenPlan.getOutputSet().size()) {
            return rewrittenPlan;
        }
        Plan tmpRewrittenPlan = rewrittenPlan;
        // After RBO, slot order may change, so need originSlotToRewrittenExprId which record
        // origin plan slot order
        List<ExprId> rewrittenPlanOutputsBeforeOptimize =
                rewrittenPlan.getOutput().stream().map(Slot::getExprId).collect(Collectors.toList());
        // run rbo job on mv rewritten plan
        CascadesContext rewrittenPlanContext = CascadesContext.initContext(
                cascadesContext.getStatementContext(), rewrittenPlan,
                cascadesContext.getCurrentJobContext().getRequiredProperties());
        rewrittenPlanContext.setMaterializedViewRewritePlanFragment(materializedViewRewritePlanFragment);
        // Tmp old disable rule variable
        Set<String> oldDisableRuleNames = rewrittenPlanContext.getStatementContext().getConnectContext()
                .getSessionVariable()
                .getDisableNereidsRuleNames();
        rewrittenPlanContext.getStatementContext().getConnectContext().getSessionVariable()
                .setDisableNereidsRules(String.join(",", ImmutableSet.of(RuleType.ADD_DEFAULT_LIMIT.name())));
        rewrittenPlanContext.getStatementContext().invalidCache(SessionVariable.DISABLE_NEREIDS_RULES);
        List<PlannerHook> removedMaterializedViewHooks = new ArrayList<>();
        try {
            if (!mvRewrite) {
                removedMaterializedViewHooks = removeMaterializedViewHooks(rewrittenPlanContext.getStatementContext());
            } else {
                // Add MaterializationContext for new cascades context
                cascadesContext.getMaterializationContexts().forEach(rewrittenPlanContext::addMaterializationContext);
            }
            rewrittenPlanContext.getConnectContext().setSkipAuth(true);
            AtomicReference<Plan> rewriteResult = new AtomicReference<>();
            rewrittenPlanContext.withPlanProcess(cascadesContext.showPlanProcess(), () -> {
                rewriteResult.set(planRewriter.apply(rewrittenPlanContext));
            });
            cascadesContext.addPlanProcesses(rewrittenPlanContext.getPlanProcesses());
            rewrittenPlan = rewriteResult.get();
        } finally {
            rewrittenPlanContext.getConnectContext().setSkipAuth(false);
            // Recover old disable rules variable
            rewrittenPlanContext.getStatementContext().getConnectContext().getSessionVariable()
                    .setDisableNereidsRules(String.join(",", oldDisableRuleNames));
            rewrittenPlanContext.getStatementContext().invalidCache(SessionVariable.DISABLE_NEREIDS_RULES);
            rewrittenPlanContext.getStatementContext().getPlannerHooks().addAll(removedMaterializedViewHooks);
        }
        if (rewrittenPlan == null) {
            return null;
        }
        if (rewrittenPlan instanceof Sink) {
            // can keep the right column order, no need to adjust
            return rewrittenPlan;
        }
        Map<ExprId, Slot> rewrittenPlanAfterOptimizedExprIdToOutputMap = Maps.newLinkedHashMap();
        for (Slot slot : rewrittenPlan.getOutput()) {
            rewrittenPlanAfterOptimizedExprIdToOutputMap.put(slot.getExprId(), slot);
        }
        List<ExprId> rewrittenPlanOutputsAfterOptimized = rewrittenPlan.getOutput().stream()
                .map(Slot::getExprId).collect(Collectors.toList());
        // If project order doesn't change, return rewrittenPlan directly
        if (rewrittenPlanOutputsBeforeOptimize.equals(rewrittenPlanOutputsAfterOptimized)) {
            return rewrittenPlan;
        }
        // the expr id would change for some rule, once happened, not check result column order
        List<NamedExpression> adjustedOrderProjects = new ArrayList<>();
        for (ExprId exprId : rewrittenPlanOutputsBeforeOptimize) {
            Slot output = rewrittenPlanAfterOptimizedExprIdToOutputMap.get(exprId);
            if (output == null) {
                // some rule change the output slot id, would cause error, so not optimize and return tmpRewrittenPlan
                return tmpRewrittenPlan;
            }
            adjustedOrderProjects.add(output);
        }
        // If project order change, return rewrittenPlan with reordered projects
        return new LogicalProject<>(adjustedOrderProjects, rewrittenPlan);
    }

    /**
     * Normalize expression such as nullable property and output slot id when plan in the plan tree
     */
    public static Plan normalizeExpressions(Plan rewrittenPlan, Plan originPlan) {
        if (rewrittenPlan.getOutput().size() != originPlan.getOutput().size()) {
            return null;
        }
        // normalize nullable
        List<NamedExpression> normalizeProjects = new ArrayList<>();
        for (int i = 0; i < originPlan.getOutput().size(); i++) {
            normalizeProjects.add(normalizeExpression(originPlan.getOutput().get(i),
                    rewrittenPlan.getOutput().get(i), false));
        }
        return new LogicalProject<>(normalizeProjects, rewrittenPlan);
    }

    /**
     * Normalize expression such as nullable property and output slot id when plan is on the top of tree
     */
    public static Plan normalizeSinkExpressions(Plan rewrittenPlan, Plan originPlan) {
        return rewrittenPlan.accept(new DefaultPlanRewriter<Void>() {
            @Override
            public Plan visitLogicalSink(LogicalSink<? extends Plan> rewrittenPlan, Void context) {
                if (rewrittenPlan.getOutput().size() != originPlan.getOutput().size()) {
                    return null;
                }
                List<NamedExpression> rewrittenPlanOutputExprList = rewrittenPlan.getOutputExprs();
                List<? extends NamedExpression> originPlanOutputExprList = originPlan.getOutput();
                if (rewrittenPlanOutputExprList.size() != originPlanOutputExprList.size()) {
                    return null;
                }
                List<Slot> childOutputs = rewrittenPlan.child().getOutput();
                Map<ExprId, Slot> childOutputByExprId = Maps.newHashMap();
                for (Slot childOutput : childOutputs) {
                    childOutputByExprId.putIfAbsent(childOutput.getExprId(), childOutput);
                }
                boolean childOutputsPositional = childOutputs.size() == rewrittenPlanOutputExprList.size();
                // a rule can change the exprIds of the child outputs without updating the sink outputs,
                // e.g. when a group by key is eliminated by a uniform predicate. The stale sink outputs
                // have to be replaced by the output which the child produces at the same position.
                boolean outputsResolvable = true;
                for (NamedExpression rewrittenExpression : rewrittenPlanOutputExprList) {
                    if (!isExpressionResolvable(rewrittenExpression, childOutputByExprId)) {
                        outputsResolvable = false;
                        break;
                    }
                }
                if (outputsResolvable
                        && rewrittenPlan.getLogicalProperties().equals(originPlan.getLogicalProperties())) {
                    return rewrittenPlan;
                }
                if (!outputsResolvable && !childOutputsPositional) {
                    // the sink outputs reference slots which the child does not produce and they can not
                    // be mapped to the child outputs by position, the rewritten plan is not usable
                    return null;
                }
                List<NamedExpression> normalizedOutputExprList = new ArrayList<>();
                for (int i = 0; i < rewrittenPlanOutputExprList.size(); i++) {
                    NamedExpression rewrittenExpression = rewrittenPlanOutputExprList.get(i);
                    if (childOutputsPositional && !isExpressionResolvable(rewrittenExpression, childOutputByExprId)) {
                        rewrittenExpression = childOutputs.get(i);
                    }
                    NamedExpression originalExpression = originPlanOutputExprList.get(i);
                    normalizedOutputExprList.add(normalizeExpression(originalExpression,
                            rewrittenExpression, true));
                }
                // Set the outputs on the sink. An output exprId which the child does not produce yet is
                // materialized by a project between the sink and the child, see withSinkOutputs.
                return withSinkOutputs(rewrittenPlan, normalizedOutputExprList);
            }
        }, null);

    }

    /**
     * Set the outputs on the sink and keep the output exprIds resolvable for the physical translation.
     *
     * <p>A sink output whose exprId the child does not produce yet, e.g. the origin exprId of a constant
     * which the view rewrite materialized with a fresh exprId, is materialized by a project between the
     * sink and its child. The outputs which the child already produces are passed through with the
     * nullable property of the child, so a rule which merges the project with the project of the child,
     * e.g. MergeProjectsCBO, derives the same nullable property and the plan keeps the logical properties
     * of the group it is inserted into.
     */
    private static Plan withSinkOutputs(LogicalSink<? extends Plan> sink, List<NamedExpression> sinkOutputs) {
        Plan child = sink.child();
        Map<ExprId, Slot> childOutputs = Maps.newHashMap();
        for (Slot childOutput : child.getOutput()) {
            childOutputs.putIfAbsent(childOutput.getExprId(), childOutput);
        }
        boolean needProject = false;
        List<NamedExpression> projectOutputs = new ArrayList<>(sinkOutputs.size());
        for (NamedExpression sinkOutput : sinkOutputs) {
            Slot childOutput = childOutputs.get(sinkOutput.getExprId());
            if (childOutput == null) {
                // the child does not produce the exprId, materialize it by the output expression
                projectOutputs.add(sinkOutput);
                needProject = true;
            } else {
                // the child already produces the exprId, pass it through with the nullable property of
                // the child, the changed nullable property of the sink output is only applied on the sink
                projectOutputs.add(childOutput);
            }
        }
        if (!needProject) {
            return sink.withOutputExprs(sinkOutputs);
        }
        // The sink outputs reference the outputs of the project, not the expressions below the project,
        // otherwise a sink which validates its output expressions, e.g. a result sink, would still see a
        // slot which the sink child does not produce.
        List<NamedExpression> projectSinkOutputs = sinkOutputs.stream()
                .map(output -> (NamedExpression) output.toSlot())
                .collect(ImmutableList.toImmutableList());
        return sink.withOutputExprs(projectSinkOutputs)
                .withChildren(new LogicalProject<>(projectOutputs, child));
    }

    private static boolean isExpressionResolvable(Expression expression, Map<ExprId, Slot> childOutputs) {
        for (Slot inputSlot : expression.getInputSlots()) {
            if (!childOutputs.containsKey(inputSlot.getExprId())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Align the outputs of a plan rewritten by a materialized view with the origin query plan, so that both plans
     * can be alternatives of one memo group.
     *
     * <p>An output keeps its exprId. The exprId of the origin output may only be substituted
     * <ul>
     *     <li>when both plans define that output as the same constant: a column which a predicate pins to a
     *     literal can be materialized with a fresh exprId, and the two plans then still compute the same value,
     *     or</li>
     *     <li>when the rewritten output describes the same column as the origin one: the name and the type have
     *     to match and the qualifier has to be kept by both sides and be equal, so that a same named column of
     *     another relation (e.g. the two relations of a self join) is not accepted.</li>
     * </ul>
     * Otherwise the two plans are not known to produce the same columns (e.g. a self join can expose two same
     * named columns of two relations) and the rewritten plan must not be used.
     */
    public static Plan alignPlanOutputWithOrigin(Plan rewrittenPlan, Plan originPlan) {
        List<Slot> originOutputs = originPlan.getOutput();
        List<Slot> rewrittenOutputs = rewrittenPlan instanceof LogicalSink
                ? ((LogicalSink<?>) rewrittenPlan).child().getOutput()
                : rewrittenPlan.getOutput();
        if (originOutputs.size() != rewrittenOutputs.size()) {
            return null;
        }
        Map<ExprId, Expression> originOutputDefinitions = collectNamedExpressionDefinitions(originPlan);
        Map<ExprId, Expression> rewrittenOutputDefinitions = collectNamedExpressionDefinitions(rewrittenPlan);
        List<NamedExpression> alignedOutputs = new ArrayList<>(originOutputs.size());
        for (int i = 0; i < originOutputs.size(); i++) {
            Slot originSlot = originOutputs.get(i);
            Slot rewrittenSlot = rewrittenOutputs.get(i);
            if (rewrittenSlot.getExprId().equals(originSlot.getExprId())) {
                if (rewrittenSlot instanceof SlotReference && rewrittenSlot.nullable() != originSlot.nullable()) {
                    alignedOutputs.add(((SlotReference) rewrittenSlot).withNullable(originSlot.nullable()));
                } else {
                    alignedOutputs.add(rewrittenSlot);
                }
                continue;
            }
            // the slot itself is not a constant, the definition of its exprId is
            Expression originDefinition = originOutputDefinitions.get(originSlot.getExprId());
            Expression rewrittenDefinition = rewrittenOutputDefinitions.get(rewrittenSlot.getExprId());
            if (!isSameConstant(rewrittenDefinition, originDefinition)
                    && !isSameColumn(rewrittenSlot, originSlot)) {
                return null;
            }
            Expression inner = rewrittenSlot.nullable() == originSlot.nullable()
                    ? rewrittenSlot
                    : (originSlot.nullable() ? new Nullable(rewrittenSlot) : new NonNullable(rewrittenSlot));
            alignedOutputs.add(new Alias(originSlot.getExprId(), inner, originSlot.getName()));
        }
        if (rewrittenPlan instanceof LogicalSink) {
            // Only the outputs of the sink have to be aligned. If an aligned exprId is not produced by the
            // child yet, withSinkOutputs materializes it, otherwise a sink which translates its outputs by
            // exprId, e.g. a file sink, can not resolve the slot.
            return withSinkOutputs((LogicalSink<?>) rewrittenPlan, alignedOutputs);
        }
        return new LogicalProject<>(alignedOutputs, rewrittenPlan);
    }

    /**
     * Whether the rewritten output describes the same column as the origin one. The rewritten plan is built by the
     * materialized view rewrite which keeps the position of the query outputs, so the name, the type, the qualifier
     * and the sub column path have to match. The qualifier has to be kept by both sides: a missing qualifier can not
     * rule out that the slot is the same named column of another relation, e.g. the two relations of a self join, so
     * an output without a qualifier is rejected and the rewritten plan is not used. This also rejects an output which
     * is added or removed and shifts the columns.
     */
    private static boolean isSameColumn(Slot rewrittenSlot, Slot originSlot) {
        if (!rewrittenSlot.getName().equalsIgnoreCase(originSlot.getName())
                || !rewrittenSlot.getDataType().equals(originSlot.getDataType())) {
            return false;
        }
        List<String> rewrittenQualifier = rewrittenSlot.getQualifier();
        List<String> originQualifier = originSlot.getQualifier();
        if (rewrittenQualifier.isEmpty() || !rewrittenQualifier.equals(originQualifier)) {
            return false;
        }
        // the sub column path is part of the column identity, e.g. variant['a'] and variant['b'] are
        // different columns although they have the same name, type and qualifier
        List<String> rewrittenSubPath = rewrittenSlot instanceof SlotReference
                ? ((SlotReference) rewrittenSlot).getSubPath() : ImmutableList.of();
        List<String> originSubPath = originSlot instanceof SlotReference
                ? ((SlotReference) originSlot).getSubPath() : ImmutableList.of();
        return rewrittenSubPath.equals(originSubPath);
    }

    private static Map<ExprId, Expression> collectNamedExpressionDefinitions(Plan plan) {
        Map<ExprId, Expression> definitions = Maps.newHashMap();
        plan.foreach(node -> {
            for (Expression expression : ((Plan) node).getExpressions()) {
                if (!(expression instanceof NamedExpression)) {
                    continue;
                }
                NamedExpression namedExpression = (NamedExpression) expression;
                Expression existing = definitions.get(namedExpression.getExprId());
                // prefer the definition which materializes the value, a plain slot reference only consumes it
                if (existing == null || (!existing.isConstant() && namedExpression.isConstant())) {
                    definitions.put(namedExpression.getExprId(), namedExpression);
                }
            }
            return false;
        });
        return definitions;
    }

    private static boolean isSameConstant(Expression rewrittenDefinition, Expression originDefinition) {
        if (rewrittenDefinition == null || originDefinition == null
                || !rewrittenDefinition.isConstant() || !originDefinition.isConstant()) {
            return false;
        }
        Expression rewrittenConstant = rewrittenDefinition instanceof Alias
                ? rewrittenDefinition.child(0) : rewrittenDefinition;
        Expression originConstant = originDefinition instanceof Alias
                ? originDefinition.child(0) : originDefinition;
        return rewrittenConstant.getDataType().equals(originConstant.getDataType())
                && rewrittenConstant.equals(originConstant);
    }

    /**
     * Normalize expression with query, keep the consistency of exprId and nullable props with
     * query
     * Keep the replacedExpression slot property is the same as the sourceExpression
     */
    public static NamedExpression normalizeExpression(
            NamedExpression sourceExpression, NamedExpression replacedExpression, boolean isSink) {
        Expression innerExpression = replacedExpression;
        boolean isExprEquals = replacedExpression.getExprId().equals(sourceExpression.getExprId());
        boolean isNullableEquals = replacedExpression.nullable() == sourceExpression.nullable();
        if (isExprEquals && isNullableEquals) {
            return replacedExpression;
        }
        if (isExprEquals && isSink && replacedExpression instanceof SlotReference) {
            // for sink, if expr id is the same, but nullable is different, should keep the same expr id
            return ((SlotReference) replacedExpression).withNullable(sourceExpression.nullable());
        }
        if (!isNullableEquals) {
            // if enable join eliminate, query maybe inner join and mv maybe outer join.
            // If the slot is at null generate side, the nullable maybe different between query and view
            // So need to force to consistent.
            innerExpression = sourceExpression.nullable()
                    ? new Nullable(replacedExpression) : new NonNullable(replacedExpression);
        }
        return new Alias(sourceExpression.getExprId(), innerExpression, sourceExpression.getName());
    }

    /** A materialized row cannot track changes to a query-only analyzer. */
    public static void checkAnalyzerOptions(StatementContext statementContext) {
        rejectAnalyzerOptions(containsAnalyzerOptions(statementContext));
    }

    /**
     * Check only the options that this refresh uses. Unlike creation, unselected SEARCH choices are allowed,
     * so a view saved before the options existed stays refreshable however many choices it has.
     */
    public static void checkSelectedAnalyzerOptions(StatementContext statementContext) {
        // The rewrite may prune a SEARCH before it records its options, as over an empty table.
        rejectAnalyzerOptions(statementContext.hasSearchAnalyzerOptions()
                || statementContext.getSearchOptionExpressions().stream()
                        .anyMatch(options -> hasAnalyzerOptions(FoldConstantRuleOnFE.evaluateWithoutContext(options))));
    }

    /** Sync views stop before SEARCH binding. Apply the query's checks to the selected value. */
    public static void checkSyncAnalyzerOptions(StatementContext statementContext,
            Map<Slot, Expression> projections, Function<Expression, Expression> fold) {
        rejectAnalyzerOptions(statementContext.hasSearchAnalyzerOptions());
        for (Expression argument : statementContext.getSearchOptionExpressions()) {
            Expression options = ExpressionUtils.replace(argument, projections);
            String json = Search.getOptionsJson(fold.apply(options));
            try {
                rejectAnalyzerOptions(SearchDslParser.hasAnalyzerOptions(json));
            } catch (IllegalArgumentException e) {
                throw new AnalysisException(e.getMessage(), e);
            }
            rejectAnalyzerOptions(anyChoiceHasAnalyzerOptions(options, fold));
        }
    }

    /** Reject a stored legacy column or filter whose MATCH carries analyzer options. */
    public static void checkStoredMatchOptions(Expr stored) {
        rejectAnalyzerOptions(hasMatchOptions(stored));
    }

    public static boolean hasMatchOptions(Expr stored) {
        return stored.anyMatch(node ->
                node instanceof MatchPredicate && ((MatchPredicate) node).getOptions() != null);
    }

    /** Reject a stored column whose SQL now binds to MATCH options, as after its UDF was dropped. */
    public static void checkReboundMatchOptions(Expression rebound) {
        rejectAnalyzerOptions(rebound.anyMatch(node ->
                node instanceof Match && ((Match) node).getOptions() != null));
    }

    private static void rejectAnalyzerOptions(boolean hasOptions) {
        if (hasOptions) {
            throw new AnalysisException("MATCH and SEARCH analyzer options are not supported "
                    + "in materialized view definitions");
        }
    }

    /** Check bound predicates and original SEARCH arguments, including filters pruned before slot binding. */
    public static boolean containsAnalyzerOptions(StatementContext statementContext) {
        return statementContext.hasSearchAnalyzerOptions() || statementContext.getSearchOptionExpressions().stream()
                .anyMatch(options -> anyChoiceHasAnalyzerOptions(options, ExpressionUtils::foldConstantArgument));
    }

    // An IF, CASE or COALESCE anywhere in the argument may choose another value at refresh or load,
    // so try each choice in the complete argument. Too many combinations count as options.
    private static boolean anyChoiceHasAnalyzerOptions(Expression options, Function<Expression, Expression> fold) {
        Deque<Expression> pending = new ArrayDeque<>();
        pending.push(options);
        int expanded = 0;
        while (!pending.isEmpty()) {
            Expression candidate = pending.pop();
            Optional<Expression> choice = candidate.collectFirst(
                    node -> getChoiceResults((Expression) node).isPresent());
            if (!choice.isPresent()) {
                if (hasAnalyzerOptions(fold.apply(candidate))) {
                    return true;
                }
                continue;
            }
            if (++expanded > MAX_OPTION_CHOICES) {
                return true;
            }
            Expression node = choice.get();
            for (Expression result : getChoiceResults(node).get()) {
                pending.push(candidate.rewriteDownShortCircuit(e -> e == node ? result : e));
            }
        }
        return false;
    }

    private static Optional<List<Expression>> getChoiceResults(Expression expression) {
        return expression instanceof Coalesce
                ? Optional.of(expression.children()) : ExpressionUtils.getCaseWhenLikeBranchResults(expression);
    }

    private static boolean hasAnalyzerOptions(Expression value) {
        if (!(value instanceof StringLikeLiteral)) {
            return false;
        }
        try {
            return SearchDslParser.hasAnalyzerOptions(((StringLikeLiteral) value).getStringValue());
        } catch (IllegalArgumentException ignored) {
            // Unused branches can contain invalid JSON. Binding validates the selected value.
            return false;
        }
    }

    /**
     * removeMaterializedViewHooks
     *
     * @return removed materialized view hooks
     */
    public static List<PlannerHook> removeMaterializedViewHooks(StatementContext statementContext) {
        List<PlannerHook> tmpMaterializedViewHooks = new ArrayList<>();
        Set<PlannerHook> otherHooks = new HashSet<>();
        for (PlannerHook hook : statementContext.getPlannerHooks()) {
            if (hook instanceof InitMaterializationContextHook) {
                tmpMaterializedViewHooks.add(hook);
            } else {
                otherHooks.add(hook);
            }
        }
        statementContext.clearMaterializedHooksBy(otherHooks);
        return tmpMaterializedViewHooks;
    }

    /**
     * Extract nondeterministic function form plan, if the function is in whiteExpressionSet,
     * the function would be considered as deterministic function and will not return
     * in the result expression result
     */
    public static List<Expression> extractMvNondeterministicFunction(Plan plan) {
        List<Expression> nondeterministicFunctions = new ArrayList<>();
        plan.accept(NondeterministicFunctionCollector.MV_INSTANCE, nondeterministicFunctions);
        return nondeterministicFunctions;
    }

    /**
     * Collect table used partitions, this is used for mv rewrite partition union
     * can not cumulative, if called multi times, should clean firstly
     */
    public static void collectTableUsedPartitions(Plan plan, CascadesContext cascadesContext) {
        // the recorded partition is based on relation id
        plan.accept(new QueryPartitionCollector(), cascadesContext);
    }

    /**
     * Decide the statementContext if contain materialized view hook or not
     */
    public static boolean containMaterializedViewHook(StatementContext statementContext) {
        for (PlannerHook plannerHook : statementContext.getPlannerHooks()) {
            // only collect when InitMaterializationContextHook exists in planner hooks
            if (plannerHook instanceof InitMaterializationContextHook) {
                return true;
            }
        }
        return false;
    }

    /**
     * Calc the chosen materialization context and all table used by final physical plan
     */
    public static Pair<Map<List<String>, MaterializationContext>, BitSet> getChosenMaterializationAndUsedTable(
            Plan physicalPlan, Map<List<String>, MaterializationContext> materializationContexts) {
        final Map<List<String>, MaterializationContext> chosenMaterializationMap = new HashMap<>();
        BitSet usedRelation = new BitSet();
        physicalPlan.accept(new DefaultPlanVisitor<Void, Map<List<String>, MaterializationContext>>() {
            @Override
            public Void visitPhysicalCatalogRelation(PhysicalCatalogRelation catalogRelation,
                    Map<List<String>, MaterializationContext> chosenMaterializationMap) {
                usedRelation.set(catalogRelation.getRelationId().asInt());
                if (!(catalogRelation instanceof PhysicalOlapScan)) {
                    return null;
                }
                PhysicalOlapScan physicalOlapScan = (PhysicalOlapScan) catalogRelation;
                OlapTable table = physicalOlapScan.getTable();
                List<String> materializationIdentifier
                        = MaterializationContext.generateMaterializationIdentifierByIndexId(table,
                        physicalOlapScan.getSelectedIndexId() == table.getBaseIndexId()
                                ? null : physicalOlapScan.getSelectedIndexId());
                MaterializationContext materializationContext = materializationContexts.get(materializationIdentifier);
                if (materializationContext == null) {
                    return null;
                }
                if (materializationContext.isFinalChosen(catalogRelation)) {
                    chosenMaterializationMap.put(materializationIdentifier, materializationContext);
                }
                return null;
            }

            @Override
            public Void visitPhysicalRelation(PhysicalRelation physicalRelation,
                    Map<List<String>, MaterializationContext> context) {
                usedRelation.set(physicalRelation.getRelationId().asInt());
                return null;
            }
        }, chosenMaterializationMap);
        return Pair.of(chosenMaterializationMap, usedRelation);
    }

    /**
     * Checks if the superset contains all of the set bits from the subset.
     *
     * @param superset The BitSet expected to contain the bits.
     * @param subset   The BitSet whose set bits are to be checked.
     * @return true if all bits set in the subset are also set in the superset, false otherwise.
     */
    public static boolean containsAll(BitSet superset, BitSet subset) {
        // Clone the subset to avoid modifying the original instance.
        BitSet temp = (BitSet) subset.clone();
        // Remove all bits from temp that are also present in the superset.
        // temp.andNot(superset) is equivalent to the operation: temp = temp AND (NOT superset)
        temp.andNot(superset);
        return temp.isEmpty();
    }

    /**
     * Check the query if Contains query operator
     * Such sql as following should return true
     * select * from orders TABLET(10098) because TABLET(10098) should return true
     * select * from orders_partition PARTITION (day_2) because PARTITION (day_2)
     * select * from orders index query_index_test because index query_index_test
     * select * from orders TABLESAMPLE(20 percent) because TABLESAMPLE(20 percent)
     * */
    public static final class TableQueryOperatorChecker extends DefaultPlanVisitor<Boolean, Void> {
        public static final TableQueryOperatorChecker INSTANCE = new TableQueryOperatorChecker();

        @Override
        public Boolean visitLogicalRelation(LogicalRelation relation, Void context) {
            if (relation instanceof LogicalFileScan) {
                LogicalFileScan fileScan = (LogicalFileScan) relation;
                // Relation scan operators can select data different from the MV refresh input.
                // Treat them as query operators until rewrite can prove equivalent semantics.
                if (fileScan.getTableSample().isPresent()
                        || fileScan.getScanParams().isPresent()
                        || fileScan.getTableSnapshot().isPresent()) {
                    return true;
                }
            }
            if (relation instanceof LogicalOlapScan) {
                LogicalOlapScan logicalOlapScan = (LogicalOlapScan) relation;
                if (logicalOlapScan.getTableSample().isPresent()) {
                    // Contain sample, select * from orders TABLESAMPLE(20 percent)
                    return true;
                }
                if (!logicalOlapScan.getManuallySpecifiedTabletIds().isEmpty()) {
                    // Contain tablets, select * from orders TABLET(10098) because TABLET(10098)
                    return true;
                }
                if (!logicalOlapScan.getManuallySpecifiedPartitions().isEmpty()) {
                    // Contain specified partitions, select * from orders_partition PARTITION (day_2)
                    return true;
                }
                if (logicalOlapScan.getSelectedIndexId() != logicalOlapScan.getTable().getBaseIndexId()) {
                    // Contains select index or use sync mv in rbo rewrite
                    // select * from orders index query_index_test
                    return true;
                }
            }
            return visit(relation, context);
        }

        @Override
        public Boolean visit(Plan plan, Void context) {
            for (Plan child : plan.children()) {
                Boolean checkResult = child.accept(this, context);
                if (checkResult) {
                    return checkResult;
                }
            }
            return false;
        }
    }

    /**
     * Check the prefix of two order key list is same from start
     */
    public static boolean isPrefixSameFromStart(List<OrderKey> queryShuttledOrderKeys,
                                                 List<OrderKey> viewShuttledOrderKeys) {
        if (queryShuttledOrderKeys == null || viewShuttledOrderKeys == null) {
            return false;
        }
        if (queryShuttledOrderKeys.size() > viewShuttledOrderKeys.size()) {
            return false;
        }
        for (int i = 0; i < queryShuttledOrderKeys.size(); i++) {
            if (!java.util.Objects.equals(queryShuttledOrderKeys.get(i), viewShuttledOrderKeys.get(i))) {
                return false;
            }
        }
        return true;
    }
}
