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

import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Id;
import org.apache.doris.common.Pair;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.mtmv.BaseColInfo;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.jobs.executor.Rewriter;
import org.apache.doris.nereids.jobs.joinorder.hypergraph.edge.JoinEdge;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.rules.exploration.ExplorationRuleFactory;
import org.apache.doris.nereids.rules.exploration.mv.Predicates.ExpressionInfo;
import org.apache.doris.nereids.rules.exploration.mv.Predicates.PredicateCompensation;
import org.apache.doris.nereids.rules.exploration.mv.Predicates.SplitPredicate;
import org.apache.doris.nereids.rules.exploration.mv.StructInfo.PartitionRemover;
import org.apache.doris.nereids.rules.exploration.mv.mapping.ExpressionMapping;
import org.apache.doris.nereids.rules.exploration.mv.mapping.RelationMapping;
import org.apache.doris.nereids.rules.exploration.mv.mapping.SlotMapping;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.rules.rewrite.MergeProjectable;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.SessionVarGuardExpr;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DateTrunc;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.literal.DateLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.TableId;
import org.apache.doris.nereids.trees.plans.algebra.CatalogRelation;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalHaving;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.TypeUtils;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.statistics.model.Statistics;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * The abstract class for all materialized view rules
 */
public abstract class AbstractMaterializedViewRule implements ExplorationRuleFactory {

    public static final Logger LOG = LogManager.getLogger(AbstractMaterializedViewRule.class);
    public static final Set<JoinType> SUPPORTED_JOIN_TYPE_SET = ImmutableSet.of(
            JoinType.INNER_JOIN,
            JoinType.LEFT_OUTER_JOIN,
            JoinType.RIGHT_OUTER_JOIN,
            JoinType.FULL_OUTER_JOIN,
            JoinType.LEFT_SEMI_JOIN,
            JoinType.RIGHT_SEMI_JOIN,
            JoinType.LEFT_ANTI_JOIN,
            JoinType.RIGHT_ANTI_JOIN,
            JoinType.NULL_AWARE_LEFT_ANTI_JOIN,
            JoinType.ASOF_LEFT_INNER_JOIN,
            JoinType.ASOF_RIGHT_INNER_JOIN,
            JoinType.ASOF_LEFT_OUTER_JOIN,
            JoinType.ASOF_RIGHT_OUTER_JOIN);

    /**
     * The abstract template method for query rewrite, it contains the main logic, try to rewrite query by
     * multi materialization every time. if exception it will catch the exception and record it to
     * materialization context.
     */
    public List<Plan> rewrite(Plan queryPlan, CascadesContext cascadesContext) {
        List<Plan> rewrittenPlans = new ArrayList<>();
        SessionVariable sessionVariable = cascadesContext.getConnectContext().getSessionVariable();
        // if available materialization list is empty, bail out
        StatementContext statementContext = cascadesContext.getStatementContext();
        if (cascadesContext.getMaterializationContexts().isEmpty()) {
            return rewrittenPlans;
        }
        if (statementContext.getMaterializedViewRewriteDuration()
                > sessionVariable.materializedViewRewriteDurationThresholdMs) {
            LOG.warn("materialized view rewrite duration is exceeded, the query queryId is {}",
                    cascadesContext.getConnectContext().getQueryIdentifier());
            MaterializationContext.makeFailWithDurationExceeded(queryPlan, cascadesContext.getMaterializationContexts(),
                    statementContext.getMaterializedViewRewriteDuration());
            return rewrittenPlans;
        }
        for (MaterializationContext materializationContext : cascadesContext.getMaterializationContexts()) {
            statementContext.getMaterializedViewStopwatch().reset().start();
            if (checkIfRewritten(queryPlan, materializationContext)) {
                continue;
            }
            // check mv plan is valid or not
            if (!isMaterializationValid(queryPlan, cascadesContext, materializationContext)) {
                continue;
            }
            // get query struct infos according to the view strut info, if valid query struct infos is empty, bail out
            List<StructInfo> queryStructInfos = getValidQueryStructInfos(queryPlan, cascadesContext,
                    materializationContext);
            if (queryStructInfos.isEmpty()) {
                continue;
            }
            long elapsed = statementContext.getMaterializedViewStopwatch().elapsed(TimeUnit.MILLISECONDS);
            statementContext.addMaterializedViewRewriteDuration(elapsed);
            SummaryProfile profile = SummaryProfile.getSummaryProfile(cascadesContext.getConnectContext());
            if (profile != null) {
                profile.addNereidsMvRewriteTime(elapsed);
            }
            for (StructInfo queryStructInfo : queryStructInfos) {
                statementContext.getMaterializedViewStopwatch().reset().start();
                if (statementContext.getMaterializedViewRewriteDuration()
                        > sessionVariable.materializedViewRewriteDurationThresholdMs) {
                    statementContext.getMaterializedViewStopwatch().stop();
                    LOG.warn("materialized view rewrite duration is exceeded, the queryId is {}",
                            cascadesContext.getConnectContext().getQueryIdentifier());
                    MaterializationContext.makeFailWithDurationExceeded(queryStructInfo.getOriginalPlan(),
                            cascadesContext.getMaterializationContexts(),
                            statementContext.getMaterializedViewRewriteDuration());
                    return rewrittenPlans;
                }
                try {
                    if (rewrittenPlans.size() < sessionVariable.getMaterializedViewRewriteSuccessCandidateNum()) {
                        rewrittenPlans.addAll(doRewrite(queryStructInfo, cascadesContext, materializationContext));
                    }
                } catch (Exception exception) {
                    LOG.warn("Materialized view rule exec fail", exception);
                    materializationContext.recordFailReason(queryStructInfo,
                            "Materialized view rule exec fail", exception::toString);
                } finally {
                    elapsed = statementContext.getMaterializedViewStopwatch().elapsed(TimeUnit.MILLISECONDS);
                    statementContext.addMaterializedViewRewriteDuration(elapsed);
                    if (profile != null) {
                        profile.addNereidsMvRewriteTime(elapsed);
                    }
                }
            }
        }
        return rewrittenPlans;
    }

    /**
     * Get valid query struct infos, if invalid record the invalid reason
     */
    protected List<StructInfo> getValidQueryStructInfos(Plan queryPlan, CascadesContext cascadesContext,
            MaterializationContext materializationContext) {
        List<StructInfo> validStructInfos = new ArrayList<>();
        // For every materialized view we should trigger refreshing struct info map
        List<StructInfo> uncheckedQueryStructInfos = MaterializedViewUtils.extractStructInfoFuzzy(queryPlan, queryPlan,
                cascadesContext, materializationContext.getCommonTableIdSet(cascadesContext.getStatementContext()));
        uncheckedQueryStructInfos.forEach(queryStructInfo -> {
            boolean valid = checkQueryPattern(queryStructInfo, cascadesContext) && queryStructInfo.isValid();
            if (!valid) {
                cascadesContext.getMaterializationContexts().forEach(ctx ->
                        ctx.recordFailReason(queryStructInfo, "Query struct info is invalid",
                                () -> String.format("query table bitmap is %s, plan is %s",
                                        queryStructInfo.getRelations(), queryPlan.treeString())
                        ));
            } else {
                validStructInfos.add(queryStructInfo);
            }
        });
        return validStructInfos;
    }

    /**
     * The abstract template method for query rewrite, it contains the main logic, try to rewrite query by
     * only one materialization every time. Different query pattern should override the sub logic.
     */
    protected List<Plan> doRewrite(StructInfo queryStructInfo, CascadesContext cascadesContext,
            MaterializationContext materializationContext) throws AnalysisException {
        List<Plan> rewriteResults = new ArrayList<>();
        if (PartitionCompensator.hasUnknownPartitionCoverage(materializationContext,
                cascadesContext.getStatementContext(), queryStructInfo.getRelationBitSet())) {
            materializationContext.recordFailReason(queryStructInfo,
                    "Query partition coverage is unavailable", () -> "");
            return rewriteResults;
        }
        StructInfo viewStructInfo = materializationContext.getStructInfo();
        // A guarded rewrite cache is built when the query session differs from the MV creation session for
        // some affectQueryResult family (e.g. a different time zone). A cache guard in a row-set /
        // grouping-affecting position (filter or join predicate, group-by, order-by, window partition or
        // order key) is an unconditional dependency: the materialized rows / groups were computed in the
        // creation session, so a query in a different session can never compensate them and must not be
        // rewritten. Guards on a pure projection output are only a dependency when the query actually
        // reads that column; that is decided later, after the output mapping is known
        // (see rewrittenPlanReadsGuardedOutput), so an unused guarded projection does not block a
        // projection-subset rewrite (e.g. a UTC MV with a guarded date_trunc output column and a query
        // that selects only the zone-invariant columns).
        if (containsCacheGuardInRowAffectingExpressions(viewStructInfo.getOriginalPlan())) {
            materializationContext.recordFailReason(queryStructInfo,
                    "Materialized view cache carries a session-variable guard in a predicate or grouping",
                    () -> String.format("the cache was built for a different session, plan is %s",
                            viewStructInfo.getOriginalPlan().treeString()));
            return rewriteResults;
        }
        MatchMode matchMode = decideMatchMode(queryStructInfo.getRelations(), viewStructInfo.getRelations(),
                cascadesContext);
        if (MatchMode.COMPLETE != matchMode && MatchMode.QUERY_PARTIAL != matchMode) {
            materializationContext.recordFailReason(queryStructInfo, "Match mode is invalid",
                    () -> String.format("matchMode is %s", matchMode));
            return rewriteResults;
        }
        SessionVariable sessionVariable = cascadesContext.getConnectContext().getSessionVariable();
        int materializedViewRelationMappingMaxCount = sessionVariable.getMaterializedViewRelationMappingMaxCount();
        List<RelationMapping> queryToViewTableMappings = RelationMapping.generate(queryStructInfo.getRelations(),
                viewStructInfo.getRelations(), materializedViewRelationMappingMaxCount);
        // if any relation in query and view can not map, bail out.
        if (queryToViewTableMappings == null) {
            materializationContext.recordFailReason(queryStructInfo,
                    "Query to view table mapping is null", () -> "");
            return rewriteResults;
        }
        for (RelationMapping queryToViewTableMapping : queryToViewTableMappings) {
            SlotMapping queryToViewSlotMapping =
                    materializationContext.getSlotMappingFromCache(queryToViewTableMapping);
            if (queryToViewSlotMapping == null) {
                queryToViewSlotMapping = SlotMapping.generate(queryToViewTableMapping);
                materializationContext.addSlotMappingToCache(queryToViewTableMapping, queryToViewSlotMapping);
            }
            if (queryToViewSlotMapping == null) {
                materializationContext.recordFailReason(queryStructInfo,
                        "Query to view slot mapping is null", () ->
                                String.format("queryToViewTableMapping relation mapping is %s",
                                        queryToViewTableMapping));
                continue;
            }
            SlotMapping viewToQuerySlotMapping = queryToViewSlotMapping.inverse();
            LogicalCompatibilityContext compatibilityContext = LogicalCompatibilityContext.from(
                    queryToViewTableMapping, viewToQuerySlotMapping, queryStructInfo, viewStructInfo);
            ComparisonResult comparisonResult = StructInfo.isGraphLogicalEquals(queryStructInfo, viewStructInfo,
                    compatibilityContext);
            if (comparisonResult.isInvalid()) {
                materializationContext.recordFailReason(queryStructInfo,
                        "The graph logic between query and view is not consistent",
                        comparisonResult::getErrorMessage);
                continue;
            }
            SplitPredicate compensatePredicates = predicatesCompensate(queryStructInfo, viewStructInfo,
                    viewToQuerySlotMapping, comparisonResult, cascadesContext);
            // Can not compensate, bail out
            if (compensatePredicates.isInvalid()) {
                materializationContext.recordFailReason(queryStructInfo,
                        "Predicate compensate fail",
                        () -> String.format("query predicates = %s,\n query equivalenceClass = %s, \n"
                                        + "view predicates = %s,\n query equivalenceClass = %s\n"
                                        + "comparisonResult = %s ", queryStructInfo.getPredicates(),
                                queryStructInfo.getEquivalenceClass(), viewStructInfo.getPredicates(),
                                viewStructInfo.getEquivalenceClass(), comparisonResult));
                continue;
            }
            Plan rewrittenPlan;
            Plan mvScan = materializationContext.getScanPlan(queryStructInfo, cascadesContext);
            Plan queryPlan = queryStructInfo.getTopPlan();
            if (compensatePredicates.isAlwaysTrue()) {
                rewrittenPlan = mvScan;
            } else {
                // Try to rewrite compensate predicates by using mv scan
                List<Expression> rewriteCompensatePredicates = rewriteExpression(compensatePredicates.toList(),
                        queryPlan, materializationContext.getShuttledExprToScanExprMapping(),
                        viewToQuerySlotMapping, compensatePredicates.getRangePredicateMap(), cascadesContext);
                if (rewriteCompensatePredicates.isEmpty()) {
                    materializationContext.recordFailReason(queryStructInfo,
                            "Rewrite compensate predicate by view fail",
                            () -> String.format("compensatePredicates = %s,\n mvExprToMvScanExprMapping = %s,\n"
                                            + "viewToQuerySlotMapping = %s",
                                    compensatePredicates, materializationContext.getShuttledExprToScanExprMapping(),
                                    viewToQuerySlotMapping));
                    continue;
                }
                rewrittenPlan = new LogicalFilter<>(Sets.newLinkedHashSet(rewriteCompensatePredicates), mvScan);
            }
            boolean checkResult = rewriteQueryByViewPreCheck(matchMode, queryStructInfo,
                    viewStructInfo, viewToQuerySlotMapping, rewrittenPlan, materializationContext,
                    comparisonResult);
            if (!checkResult) {
                continue;
            }
            // Rewrite query by view
            rewrittenPlan = rewriteQueryByView(matchMode, queryStructInfo, viewStructInfo, viewToQuerySlotMapping,
                    rewrittenPlan, materializationContext, cascadesContext);
            // Deferred cache-guard rejection: the rewrite's dependencies (which view outputs the query maps
            // to, and which predicates get compensated) are only known now. A rewrite that reads a
            // cache-guarded value would silently return the creation-session materialization (e.g. the UTC
            // day boundary of a date_trunc output column), so it is rejected; a guard on a view output the
            // query does not read never reaches the rewritten plan and is harmless, and recomputing the same
            // value from the independent raw scan columns is evaluated in the query session and stays valid.
            if (rewrittenPlan != null && rewrittenPlanReadsGuardedOutput(
                    rewrittenPlan, materializationContext)) {
                Plan guardedRewrittenPlan = rewrittenPlan;
                materializationContext.recordFailReason(queryStructInfo,
                        "Materialized view cache carries a session-variable guard",
                        () -> String.format("the rewritten plan reads a guarded value, plan is %s",
                                guardedRewrittenPlan.treeString()));
                continue;
            }
            // This is needed whenever by pre rbo mv rewrite or final cbo rewrite, because the following optimize
            // has the partition prune, this is important for the baseTableNeedUnionPartitionNameSet.addAll code
            // in method calcInvalidPartitions, such as mv has 17, 18, 19 three partitions, 18 is invalid as insert data
            // get mv valid partitions is only 18(query only used 18), 17 and 19 should not be added on base table
            // mvNeedRemovePartitionNameSet is 17,19 (because not partition pruned)
            // baseTableNeedUnionPartitionNameSet contains all mvNeedRemovePartitionNameSet, the result is (17, 19)
            // this is not correct, so the rewrittenPlan need to be partition pruned
            rewrittenPlan = MaterializedViewUtils.rewriteByRules(cascadesContext,
                    childContext -> {
                        Rewriter.getWholeTreeRewriter(childContext).execute();
                        return childContext.getRewritePlan();
                    }, rewrittenPlan, queryPlan, false, true);
            if (rewrittenPlan == null) {
                continue;
            }
            // Validate partition coverage even when union compensation is disabled.
            if (PartitionCompensator.needUnionRewrite(materializationContext, cascadesContext.getStatementContext())) {
                MTMV mtmv = ((AsyncMaterializationContext) materializationContext).getMtmv();
                Map<List<String>, Set<String>> queryUsedPartitions = PartitionCompensator.getQueryUsedPartitions(
                        cascadesContext.getStatementContext(), queryStructInfo.getRelationBitSet());
                Set<MTMVRelatedTableIf> pctTables = mtmv.getMvPartitionInfo().getPctTables();
                boolean relateTableUsedPartitionsAnyNull = false;
                boolean relateTableUsedPartitionsAllEmpty = true;
                for (MTMVRelatedTableIf tableIf : pctTables) {
                    Set<String> queryUsedPartition = queryUsedPartitions.get(tableIf.getFullQualifiers());
                    relateTableUsedPartitionsAnyNull |= queryUsedPartition == null;
                    if (queryUsedPartition == null) {
                        continue;
                    }
                    relateTableUsedPartitionsAllEmpty &= queryUsedPartition.isEmpty();
                }
                if (relateTableUsedPartitionsAnyNull || relateTableUsedPartitionsAllEmpty) {
                    materializationContext.recordFailReason(queryStructInfo,
                            String.format("queryUsedPartition is all null or empty but needUnionRewrite, "
                                            + "queryUsedPartitions is %s, queryId is %s",
                                    queryUsedPartitions,
                                    cascadesContext.getConnectContext().getQueryIdentifier()),
                            () -> String.format(
                                    "queryUsedPartition is all null or empty but needUnionRewrite, "
                                            + "queryUsedPartitions is %s, queryId is %s",
                                    queryUsedPartitions,
                                    cascadesContext.getConnectContext().getQueryIdentifier()));
                    if (LOG.isDebugEnabled()) {
                        LOG.debug(String.format(
                                "queryUsedPartition is all null or empty but needUnionRewrite, "
                                        + "queryUsedPartitions is %s, queryId is %s",
                                queryUsedPartitions,
                                cascadesContext.getConnectContext().getQueryIdentifier()));
                    }
                    return rewriteResults;
                }
                Pair<Map<BaseTableInfo, Set<String>>, Map<BaseColInfo, Set<String>>> invalidPartitions;
                try {
                    invalidPartitions = calcInvalidPartitions(queryUsedPartitions, rewrittenPlan,
                            cascadesContext, (AsyncMaterializationContext) materializationContext);
                } catch (AnalysisException e) {
                    materializationContext.recordFailReason(queryStructInfo,
                            "Calc invalid partitions fail",
                            () -> String.format("Calc invalid partitions fail, mv partition names are %s",
                                    mtmv.getPartitions()));
                    LOG.warn("Calc invalid partitions fail", e);
                    continue;
                }
                if (invalidPartitions == null) {
                    materializationContext.recordFailReason(queryStructInfo,
                            "mv can not offer any partition for query",
                            () -> String.format("mv partition info %s", mtmv.getMvPartitionInfo()));
                    // if mv can not offer any partition for query, query rewrite bail out to avoid cycle run
                    return rewriteResults;
                }
                boolean needRemoveMvPartitions = !invalidPartitions.key().isEmpty();
                boolean needBaseTableUnion = !invalidPartitions.value().isEmpty();
                if (needBaseTableUnion && !sessionVariable.isEnableMaterializedViewUnionRewrite()) {
                    materializationContext.recordFailReason(queryStructInfo,
                            "Base table partition compensation is disabled",
                            () -> String.format("base table partitions requiring compensation: %s",
                                    invalidPartitions.value()));
                    return rewriteResults;
                }
                if (needBaseTableUnion && !canUnionRewrite(queryPlan,
                        (AsyncMaterializationContext) materializationContext, cascadesContext)) {
                    materializationContext.recordFailReason(queryStructInfo,
                            "need compensate union all, but can not, because the query structInfo",
                            () -> String.format("mv partition info is %s, and the query plan is %s",
                                    mtmv.getMvPartitionInfo(), queryPlan.treeString()));
                    return rewriteResults;
                }
                if (needRemoveMvPartitions) {
                    rewrittenPlan = rewrittenPlan.accept(new PartitionRemover(), invalidPartitions.key());
                }
                if (needBaseTableUnion) {
                    Pair<Plan, Boolean> planAndNeedAddFilterPair =
                            StructInfo.addFilterOnTableScan(queryPlan, invalidPartitions.value(), cascadesContext);
                    if (planAndNeedAddFilterPair == null) {
                        materializationContext.recordFailReason(queryStructInfo,
                                "Add filter to base table fail when union rewrite",
                                () -> String.format("invalidPartitions are %s, queryPlan is %s",
                                        invalidPartitions, queryPlan.treeString()));
                        continue;
                    }
                    if (planAndNeedAddFilterPair.value()) {
                        List<Plan> children = Lists.newArrayList(rewrittenPlan, planAndNeedAddFilterPair.key());
                        // Union query materialized view and source table
                        rewrittenPlan = new LogicalUnion(Qualifier.ALL,
                                queryPlan.getOutput().stream().map(NamedExpression.class::cast)
                                        .collect(Collectors.toList()),
                                children.stream()
                                        .map(plan -> plan.getOutput().stream()
                                                .map(slot -> (SlotReference) slot.toSlot())
                                                .collect(Collectors.toList()))
                                        .collect(Collectors.toList()),
                                ImmutableList.of(),
                                false,
                                children);
                    }
                }
            }
            List<Slot> rewrittenPlanOutput = rewrittenPlan.getOutput();
            rewrittenPlan = MaterializedViewUtils.normalizeExpressions(rewrittenPlan, queryPlan);
            if (rewrittenPlan == null) {
                // maybe virtual slot reference added automatically
                materializationContext.recordFailReason(queryStructInfo,
                        "RewrittenPlan output logical properties is different with target group",
                        () -> String.format("materialized view rule normalizeExpressions, output size between "
                                        + "origin and rewritten plan is different, rewritten output is %s, "
                                        + "origin output is %s",
                                rewrittenPlanOutput, queryPlan.getOutput()));
                continue;
            }
            // Merge project
            rewrittenPlan = MaterializedViewUtils.rewriteByRules(cascadesContext,
                    childContext -> {
                        Rewriter.getCteChildrenRewriter(childContext,
                                ImmutableList.of(Rewriter.bottomUp(new MergeProjectable()))
                        ).execute();
                        return childContext.getRewritePlan();
                    }, rewrittenPlan, queryPlan, false);
            if (!isOutputValid(queryPlan, rewrittenPlan)) {
                LogicalProperties logicalProperties = rewrittenPlan.getLogicalProperties();
                materializationContext.recordFailReason(queryStructInfo,
                        "RewrittenPlan output logical properties is different with target group",
                        () -> String.format("planOutput logical"
                                        + " properties = %s,\n groupOutput logical properties = %s",
                                logicalProperties, queryPlan.getLogicalProperties()));
                continue;
            }
            // need to collect table partition again, because the rewritten plan would contain new relation
            // and the rewritten plan would part in rewritten later, the table used partition info is needed
            // for later rewrite
            // record new mv relation id to table in statement context for nest rewrite, because in nest rewrite,
            // would get query struct info by mv struct info, if not record,
            // MaterializedViewUtils.transformToCommonTableId would fail
            long startTimeMs = TimeUtils.getStartTimeMs();
            try {
                MaterializedViewUtils.collectTableUsedPartitions(rewrittenPlan, cascadesContext);
            } finally {
                SummaryProfile summaryProfile = SummaryProfile.getSummaryProfile(cascadesContext.getConnectContext());
                if (summaryProfile != null) {
                    summaryProfile.addCollectTablePartitionTime(TimeUtils.getElapsedTimeMs(startTimeMs));
                }
            }
            trySetStatistics(materializationContext, cascadesContext);
            // Derive the operative column for materialized view scan
            rewrittenPlan = deriveOperativeColumn(rewrittenPlan, queryStructInfo,
                    materializationContext.getShuttledExprToScanExprMapping(), viewToQuerySlotMapping,
                    materializationContext);
            rewriteResults.add(rewrittenPlan);
            recordIfRewritten(queryStructInfo.getOriginalPlan(), materializationContext, cascadesContext);
            resetMaterializationContext(materializationContext, cascadesContext);
        }
        return rewriteResults;
    }

    // reset some materialization context state after one materialized view written successfully
    private void resetMaterializationContext(MaterializationContext currentContext,
                                             CascadesContext cascadesContext) {
        // If rewrite successfully, try to clear mv scan currently because it maybe used again
        currentContext.clearScanPlan(cascadesContext);
    }

    // Set materialization context statistics to statementContext for cost estimate later
    // this should be called before MaterializationContext.clearScanPlan because clearScanPlan change the
    // mv scan plan relation id
    private static void trySetStatistics(MaterializationContext context, CascadesContext cascadesContext) {
        Optional<Pair<Id, Statistics>> materializationPlanStatistics = context.getPlanStatistics(cascadesContext);
        if (materializationPlanStatistics.isPresent() && materializationPlanStatistics.get().key() != null) {
            cascadesContext.getStatementContext().addStatistics(materializationPlanStatistics.get().key(),
                    materializationPlanStatistics.get().value());
        }
    }

    /**
     * Not all query after rewritten successfully can compensate union all
     * Such as:
     * mv def sql is as following, partition column is a
     * select a, b, count(*) from t1 group by a, b
     * Query is as following:
     * select b, count(*) from t1 group by b, after rewritten by materialized view successfully
     * If mv part partition is invalid, can not compensate union all, because result is wrong after
     * compensate union all.
     */
    protected boolean canUnionRewrite(Plan queryPlan, AsyncMaterializationContext context,
            CascadesContext cascadesContext) {
        return true;
    }

    /**
     * Check the logical properties of rewritten plan by mv is the same with source plan
     * if same return true, if different return false
     */
    protected boolean isOutputValid(Plan sourcePlan, Plan rewrittenPlan) {
        if (sourcePlan.getGroupExpression().isPresent() && !rewrittenPlan.getLogicalProperties()
                .equals(sourcePlan.getGroupExpression().get().getOwnerGroup().getLogicalProperties())) {
            return false;
        }
        return sourcePlan.getLogicalProperties().equals(rewrittenPlan.getLogicalProperties());
    }

    /**
     * Partition will be pruned in query then add the pruned partitions to select partitions field of
     * catalog relation.
     * Maybe only some partitions is invalid in materialized view, or base table maybe add new partition
     * So we should calc the invalid partition used in query
     * @return the key in pair is mvNeedRemovePartitionNameSet, the value in pair is baseTableNeedUnionPartitionNameSet
     */
    protected Pair<Map<BaseTableInfo, Set<String>>, Map<BaseColInfo, Set<String>>> calcInvalidPartitions(
            Map<List<String>, Set<String>> queryUsedBaseTablePartitionMap,
            Plan rewrittenPlan,
            CascadesContext cascadesContext,
            AsyncMaterializationContext materializationContext)
            throws AnalysisException {
        return PartitionCompensator.calcInvalidPartitions(queryUsedBaseTablePartitionMap, rewrittenPlan,
                materializationContext, cascadesContext);
    }

    /**
    * Query rewrite result may output origin plan , this will cause loop.
    * if return origin plan, need add check hear.
    */
    protected boolean rewriteQueryByViewPreCheck(MatchMode matchMode, StructInfo queryStructInfo,
            StructInfo viewStructInfo, SlotMapping viewToQuerySlotMapping, Plan tempRewritedPlan,
            MaterializationContext materializationContext, ComparisonResult comparisonResult) {
        if (materializationContext instanceof SyncMaterializationContext
                && queryStructInfo.getBottomPlan() instanceof LogicalOlapScan) {
            LogicalOlapScan olapScan = (LogicalOlapScan) queryStructInfo.getBottomPlan();
            if (olapScan.getSelectedIndexId() != olapScan.getTable().getBaseIndexId()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Rewrite query by view, for aggregate or join rewriting should be different inherit class implementation
     */
    protected Plan rewriteQueryByView(MatchMode matchMode, StructInfo queryStructInfo, StructInfo viewStructInfo,
            SlotMapping viewToQuerySlotMapping, Plan tempRewritedPlan, MaterializationContext materializationContext,
            CascadesContext cascadesContext) {
        return tempRewritedPlan;
    }

    /**
     * Use target expression to represent the source expression. Visit the source expression,
     * try to replace the source expression with target expression in targetExpressionMapping, if found then
     * replace the source expression by target expression mapping value.
     *
     * @param sourceExpressionsToWrite the source expression to write by target expression
     * @param sourcePlan the source plan witch the source expression belong to
     * @param targetExpressionMapping target expression mapping, if finding the expression in key set of the mapping
     *         then use the corresponding value of mapping to replace it
     */
    protected List<Expression> rewriteExpression(List<? extends Expression> sourceExpressionsToWrite, Plan sourcePlan,
            ExpressionMapping targetExpressionMapping, SlotMapping targetToSourceMapping,
            Map<Expression, ExpressionInfo> queryExprToInfoMap, CascadesContext cascadesContext) {
        // Firstly, rewrite the target expression using source with inverse mapping
        // then try to use the target expression to represent the query. if any of source expressions
        // could not be represented by target expressions, return null.
        // generate target to target replacement expression mapping, and change target expression to source based
        List<? extends Expression> sourceShuttledExpressions = ExpressionUtils.shuttleExpressionWithLineage(
                sourceExpressionsToWrite, sourcePlan);
        ExpressionMapping expressionMappingKeySourceBased = targetExpressionMapping.keyPermute(targetToSourceMapping);
        // target to target replacement expression mapping, because mv is 1:1 so get the first element
        List<Map<Expression, Expression>> flattenExpressionMap = expressionMappingKeySourceBased.flattenMap();
        Map<Expression, Expression> targetToTargetReplacementMappingQueryBased =
                flattenExpressionMap.get(0);

        // viewExprParamToDateTruncMap is {slot#0 : date_trunc(slot#0, 'day')}
        Map<Expression, DateTrunc> viewExprParamToDateTruncMap = new HashMap<>();
        targetToTargetReplacementMappingQueryBased.keySet().forEach(expr -> {
            if (expr instanceof DateTrunc) {
                viewExprParamToDateTruncMap.put(expr.child(0), (DateTrunc) expr);
            }
        });

        List<Expression> rewrittenExpressions = new ArrayList<>();
        for (int exprIndex = 0; exprIndex < sourceShuttledExpressions.size(); exprIndex++) {
            Expression expressionShuttledToRewrite = sourceShuttledExpressions.get(exprIndex);
            if (expressionShuttledToRewrite.isConstant()) {
                // a constant expression needs no counterpart in the view: e.g. the query column is pinned to a
                // literal by a predicate, or it is materialized as a constant above an aggregate, so the view does
                // not have to output it
                rewrittenExpressions.add(expressionShuttledToRewrite);
                continue;
            }
            final Set<Expression> slotsToRewrite =
                    expressionShuttledToRewrite.collectToSet(expression -> expression instanceof Slot);

            final Set<SlotReference> variants =
                    expressionShuttledToRewrite.collectToSet(expression -> expression instanceof SlotReference
                            && ((SlotReference) expression).getDataType() instanceof VariantType);
            extendMappingByVariant(variants, targetToTargetReplacementMappingQueryBased);
            Expression replacedExpression = ExpressionUtils.replace(expressionShuttledToRewrite,
                    targetToTargetReplacementMappingQueryBased);
            Set<Expression> replacedExpressionSlotQueryUsed = replacedExpression.collect(slotsToRewrite::contains);
            if (!replacedExpressionSlotQueryUsed.isEmpty()) {
                // if contains any slot to rewrite, which means could not be rewritten by target,
                // expressionShuttledToRewrite is slot#0 > '2024-01-01' but mv plan output is date_trunc(slot#0, 'day')
                // which would try to rewrite
                if (viewExprParamToDateTruncMap.isEmpty()
                        || expressionShuttledToRewrite.children().isEmpty()
                        || !(expressionShuttledToRewrite instanceof ComparisonPredicate)) {
                    // view doesn't have date_trunc, or
                    // expressionShuttledToRewrite is not ComparisonPredicate, bail out
                    return ImmutableList.of();
                }
                Expression queryShuttledExprParam = expressionShuttledToRewrite.child(0);
                Expression queryOriginalExpr = sourceExpressionsToWrite.get(exprIndex);
                if (!queryExprToInfoMap.containsKey(queryOriginalExpr)
                        || !viewExprParamToDateTruncMap.containsKey(queryShuttledExprParam)) {
                    // query expr contains expression info or mv out contains date_trunc expression,
                    // if not, could not try to be rewritten by view date_trunc, bail out
                    return ImmutableList.of();
                }
                Map<Expression, Expression> datetruncMap = new HashMap<>();
                Literal queryUsedLiteral = queryExprToInfoMap.get(queryOriginalExpr).literal;
                if (!(queryUsedLiteral instanceof DateLiteral)) {
                    return ImmutableList.of();
                }
                datetruncMap.put(queryShuttledExprParam, queryUsedLiteral);
                Expression dateTruncWithLiteral = ExpressionUtils.replace(
                        viewExprParamToDateTruncMap.get(queryShuttledExprParam), datetruncMap);
                Expression foldedExpressionWithLiteral = FoldConstantRuleOnFE.evaluate(dateTruncWithLiteral,
                        new ExpressionRewriteContext(cascadesContext));
                if (!(foldedExpressionWithLiteral instanceof DateLiteral)) {
                    return ImmutableList.of();
                }
                if (foldedExpressionWithLiteral.equals(queryUsedLiteral)) {
                    // after date_trunc simplify if equals to original expression, expr could be rewritten by mv
                    replacedExpression = ExpressionUtils.replace(expressionShuttledToRewrite,
                            targetToTargetReplacementMappingQueryBased,
                            viewExprParamToDateTruncMap);
                }
                if (replacedExpression.anyMatch(slotsToRewrite::contains)) {
                    // has expression not rewritten successfully, bail out
                    return ImmutableList.of();
                }
            }
            rewrittenExpressions.add(replacedExpression);
        }
        return rewrittenExpressions;
    }

    /**
     * if query contains variant slot reference, extend the expression mapping for rewrite
     * such as targetToTargetReplacementMappingQueryBased is
     * id#0 -> id#8
     * type#1 -> type#9
     * payload#4 -> payload#10
     * query variants is payload['issue']['number']#20
     * then we can add payload['issue']['number']#20 -> element_at(element_at(payload#10, 'issue'), 'number')
     * to targetToTargetReplacementMappingQueryBased
     * */
    private void extendMappingByVariant(Set<SlotReference> queryVariants,
            Map<Expression, Expression> targetToTargetReplacementMappingQueryBased) {
        if (queryVariants.isEmpty()) {
            return;
        }
        Map<List<String>, Expression> viewNameToExprMap = new HashMap<>();
        for (Map.Entry<Expression, Expression> targetExpressionEntry :
                targetToTargetReplacementMappingQueryBased.entrySet()) {
            if (targetExpressionEntry.getKey() instanceof SlotReference
                    && ((SlotReference) targetExpressionEntry.getKey()).getDataType() instanceof VariantType) {
                SlotReference targetSlotReference = (SlotReference) targetExpressionEntry.getKey();
                List<String> nameIdentifier = new ArrayList<>(targetSlotReference.getQualifier());
                nameIdentifier.add(targetSlotReference.getName());
                nameIdentifier.addAll(targetSlotReference.getSubPath());
                viewNameToExprMap.put(nameIdentifier, targetExpressionEntry.getValue());
            }
        }
        if (viewNameToExprMap.isEmpty()) {
            return;
        }
        Map<List<String>, SlotReference> queryNameAndExpressionMap = new HashMap<>();
        for (SlotReference slotReference : queryVariants) {
            List<String> nameIdentifier = new ArrayList<>(slotReference.getQualifier());
            nameIdentifier.add(slotReference.getName());
            nameIdentifier.addAll(slotReference.getSubPath());
            queryNameAndExpressionMap.put(nameIdentifier, slotReference);
        }
        for (Map.Entry<List<String>, ? extends Expression> queryNameEntry : queryNameAndExpressionMap.entrySet()) {
            Expression minExpr = null;
            List<String> minCompensateName = null;
            for (Map.Entry<List<String>, Expression> entry : viewNameToExprMap.entrySet()) {
                if (!containsAllWithOrder(queryNameEntry.getKey(), entry.getKey())) {
                    continue;
                }
                List<String> removedQueryName = new ArrayList<>(queryNameEntry.getKey());
                removedQueryName.removeAll(entry.getKey());
                if (minCompensateName == null) {
                    minCompensateName = removedQueryName;
                    minExpr = entry.getValue();
                }
                if (removedQueryName.size() < minCompensateName.size()) {
                    minCompensateName = removedQueryName;
                    minExpr = entry.getValue();
                }
            }
            if (minExpr != null) {
                targetToTargetReplacementMappingQueryBased.put(queryNameEntry.getValue(),
                        constructElementAt(minExpr, minCompensateName));
            }
        }
    }

    /**
     * Derive the operative column for materialized view scan, if the operative column in query can be
     * represented by the operative column in materialized view, then set the operative column in
     * materialized view scan, otherwise return the materialized view scan without operative column
     */
    private static Plan deriveOperativeColumn(Plan rewrittenPlan, StructInfo queryStructInfo,
            ExpressionMapping targetExpressionMapping, SlotMapping targetToSourceMapping,
            MaterializationContext materializationContext) {
        ExpressionMapping expressionMappingKeySourceBased = targetExpressionMapping.keyPermute(targetToSourceMapping);
        // target to target replacement expression mapping, because mv is 1:1 so get first element
        List<Map<Expression, Expression>> flattenExpressionMap = expressionMappingKeySourceBased.flattenMap();
        Map<Expression, Expression> targetToTargetReplacementMappingQueryBased =
                flattenExpressionMap.get(0);
        final Multimap<NamedExpression, Slot> slotMapping = ArrayListMultimap.create();
        for (Map.Entry<Expression, Expression> entry : targetToTargetReplacementMappingQueryBased.entrySet()) {
            if (entry.getValue() instanceof Slot) {
                entry.getKey().collect(NamedExpression.class::isInstance).forEach(
                        namedExpression -> slotMapping.put(
                                (NamedExpression) namedExpression, (Slot) entry.getValue()));
            }
        }
        Set<Slot> operativeSlots = new HashSet<>();
        for (CatalogRelation relation : queryStructInfo.getRelations()) {
            List<Slot> relationOperativeSlots = relation.getOperativeSlots();
            if (relationOperativeSlots.isEmpty()) {
                continue;
            }
            for (Slot slot : relationOperativeSlots) {
                Collection<Slot> mvOutputSlots = slotMapping.get(slot);
                if (!mvOutputSlots.isEmpty()) {
                    operativeSlots.addAll(mvOutputSlots);
                }
            }
        }
        return rewrittenPlan.accept(new DefaultPlanRewriter<MaterializationContext>() {
            @Override
            public Plan visitLogicalOlapScan(LogicalOlapScan olapScan, MaterializationContext context) {
                if (context.generateMaterializationIdentifier().equals(olapScan.getTable().getFullQualifiers())) {
                    return olapScan.withOperativeSlots(operativeSlots);
                }
                return super.visitLogicalOlapScan(olapScan, context);
            }
        }, materializationContext);
    }

    private static Expression constructElementAt(Expression target, List<String> atList) {
        Expression elementAt = target;
        for (String at : atList) {
            elementAt = new ElementAt(elementAt, new VarcharLiteral(at));
        }
        return elementAt;
    }

    // source names is contain all target with order or not
    private static boolean containsAllWithOrder(List<String> sourceNames, List<String> targetNames) {
        if (sourceNames.size() < targetNames.size()) {
            return false;
        }
        for (int index = 0; index < targetNames.size(); index++) {
            String sourceName = sourceNames.get(index);
            String targetName = targetNames.get(index);
            if (sourceName == null || targetName == null) {
                return false;
            }
            if (!sourceName.equals(targetName)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Compensate mv predicates by query predicates, compensate predicate result is query based.
     * Such as a > 5 in mv, and a > 10 in query, the compensatory predicate is a > 10.
     * For another example as following:
     * predicate a = b in mv, and a = b and c = d in query, the compensatory predicate is c = d
     */
    protected SplitPredicate predicatesCompensate(
            StructInfo queryStructInfo,
            StructInfo viewStructInfo,
            SlotMapping viewToQuerySlotMapping,
            ComparisonResult comparisonResult,
            CascadesContext cascadesContext
    ) {
        // TODO: Use set of list? And consider view expr
        List<Expression> queryPulledUpExpressions = ImmutableList.copyOf(comparisonResult.getQueryExpressions());
        // set pulled up expression to queryStructInfo predicates and update related predicates
        if (!queryPulledUpExpressions.isEmpty()) {
            queryStructInfo = queryStructInfo.withPredicates(
                    queryStructInfo.getPredicates().mergePulledUpPredicates(queryPulledUpExpressions));
        }
        List<Expression> viewPulledUpExpressions = ImmutableList.copyOf(comparisonResult.getViewExpressions());
        // set pulled up expression to viewStructInfo predicates and update related predicates
        if (!viewPulledUpExpressions.isEmpty()) {
            viewStructInfo = viewStructInfo.withPredicates(
                    viewStructInfo.getPredicates().mergePulledUpPredicates(viewPulledUpExpressions));
        }
        // if the join type in query and mv plan is different, we should check query is have the
        // filters which rejects null
        Set<Set<Slot>> requireNoNullableViewSlot = comparisonResult.getViewNoNullableSlot();
        // check query is use the null reject slot which view comparison need
        if (!requireNoNullableViewSlot.isEmpty()) {
            // Required null-reject slots are recorded on the view side. Map query slots to view slots
            // before checking whether query predicates or INNER JoinEdges can reject those null rows.
            SlotMapping queryToViewMapping = viewToQuerySlotMapping.inverse();
            Optional<Set<Expression>> queryBasedNullRejectCompensationPredicates =
                    getQueryBasedNullRejectCompensationPredicates(
                            requireNoNullableViewSlot,
                            queryStructInfo.getPredicates().getPulledUpPredicates(), queryToViewMapping,
                            queryStructInfo, viewStructInfo, viewToQuerySlotMapping, cascadesContext);
            if (!queryBasedNullRejectCompensationPredicates.isPresent()) {
                queryStructInfo = queryStructInfo.withPredicates(queryStructInfo.getPredicates()
                        .mergePulledUpPredicates(comparisonResult.getQueryAllPulledUpExpressions()));
                queryBasedNullRejectCompensationPredicates = getQueryBasedNullRejectCompensationPredicates(
                        requireNoNullableViewSlot, queryStructInfo.getPredicates().getPulledUpPredicates(),
                        queryToViewMapping, queryStructInfo, viewStructInfo, viewToQuerySlotMapping, cascadesContext);
            }
            if (!queryBasedNullRejectCompensationPredicates.isPresent()) {
                return SplitPredicate.INVALID_INSTANCE;
            }
            if (!queryBasedNullRejectCompensationPredicates.get().isEmpty()) {
                queryStructInfo = queryStructInfo.withPredicates(queryStructInfo.getPredicates()
                        .mergePulledUpPredicates(queryBasedNullRejectCompensationPredicates.get()));
            }
        }
        // compensate couldNot PulledUp Conjunctions
        Map<Expression, ExpressionInfo> couldNotPulledUpCompensateConjunctions =
                Predicates.compensateCouldNotPullUpPredicates(queryStructInfo, viewStructInfo,
                viewToQuerySlotMapping, comparisonResult);
        if (couldNotPulledUpCompensateConjunctions == null) {
            return SplitPredicate.INVALID_INSTANCE;
        }
        PredicateCompensation finalPredicateCompensation =
                Predicates.compensatePredicates(queryStructInfo, viewStructInfo,
                        viewToQuerySlotMapping, comparisonResult, cascadesContext,
                        aggregateOutputIsRecomputed(queryStructInfo, viewStructInfo));
        if (finalPredicateCompensation == null) {
            return SplitPredicate.INVALID_INSTANCE;
        }
        return finalPredicateCompensation.toSplitPredicate();
    }

    /**
     * Whether the rewrite answers the query by aggregating the view rows again, instead of reading the
     * aggregate values that the view stored. A predicate the view enforced over its own aggregate output
     * says nothing about such a recomputed value, so compensation can not treat it as redundant.
     */
    protected boolean aggregateOutputIsRecomputed(StructInfo queryStructInfo, StructInfo viewStructInfo) {
        return false;
    }

    /**
     * Check whether query-side null-reject evidence covers each required view-side slot set.
     *
     * <p>The check is view-based because the required null-reject slots come from the MV join graph.
     * The returned compensation predicates are query-based because they will be merged into queryStructInfo.
     *
     * <p>Return meanings:
     * Optional.empty(): no valid proof, or no safe output slot can carry the compensation predicate.
     * Optional.of(emptySet()): existing query predicates already provide the required null-reject.
     * Optional.of(nonEmptySet): INNER JoinEdge proof must be materialized as these IS NOT NULL predicates.
     */
    private Optional<Set<Expression>> getQueryBasedNullRejectCompensationPredicates(
            Set<Set<Slot>> requireNoNullableViewSlot,
            Set<Expression> queryPredicates,
            SlotMapping queryToViewMapping,
            StructInfo queryStructInfo,
            StructInfo viewStructInfo,
            SlotMapping viewToQueryMapping,
            CascadesContext cascadesContext) {
        Set<Slot> predicateNullRejectViewSlots = getViewBasedNullRejectSlots(
                getPredicateNullRejectSlots(queryPredicates, cascadesContext), queryToViewMapping, queryStructInfo);
        Set<Slot> innerJoinNullRejectViewSlots = getViewBasedNullRejectSlots(
                getInnerJoinNullRejectSlots(queryStructInfo, cascadesContext), queryToViewMapping, queryStructInfo);
        Set<Slot> allNullRejectViewSlots = new HashSet<>(predicateNullRejectViewSlots);
        allNullRejectViewSlots.addAll(innerJoinNullRejectViewSlots);
        if (allNullRejectViewSlots.isEmpty()) {
            return Optional.empty();
        }
        Set<Slot> viewOutputSlots = viewStructInfo.getPlanOutputShuttledExpressions().stream()
                .filter(Slot.class::isInstance)
                .map(Slot.class::cast)
                .collect(Collectors.toSet());
        Map<SlotReference, SlotReference> viewToQuerySlotReferenceMap = viewToQueryMapping.toSlotReferenceMap();
        Set<Expression> compensationPredicates = new HashSet<>();
        for (Set<Slot> requiredViewSlots : getShuttledRequireNoNullableViewSlots(
                requireNoNullableViewSlot, viewStructInfo)) {
            if (Sets.intersection(requiredViewSlots, allNullRejectViewSlots).isEmpty()) {
                return Optional.empty();
            }
            if (!Sets.intersection(requiredViewSlots, predicateNullRejectViewSlots).isEmpty()) {
                continue;
            }
            Optional<Slot> compensationViewSlot = findCompensationViewSlot(
                    requiredViewSlots, viewOutputSlots, innerJoinNullRejectViewSlots);
            if (!compensationViewSlot.isPresent()) {
                return Optional.empty();
            }
            Slot querySlot = viewToQuerySlotReferenceMap.get(compensationViewSlot.get());
            if (querySlot == null) {
                return Optional.empty();
            }
            compensationPredicates.add(new Not(new IsNull(querySlot), false));
        }
        return Optional.of(compensationPredicates);
    }

    private Set<Slot> getPredicateNullRejectSlots(Set<Expression> queryPredicates, CascadesContext cascadesContext) {
        Set<Slot> nullRejectSlots = new HashSet<>();
        for (Expression queryPredicate : queryPredicates) {
            TypeUtils.isNotNull(queryPredicate).ifPresent(nullRejectSlots::add);
        }
        for (Expression inferredNotNull : ExpressionUtils.inferNotNull(queryPredicates, cascadesContext)) {
            TypeUtils.isNotNull(inferredNotNull).ifPresent(nullRejectSlots::add);
        }
        return nullRejectSlots;
    }

    private Set<Slot> getInnerJoinNullRejectSlots(StructInfo queryStructInfo, CascadesContext cascadesContext) {
        Set<Slot> nullRejectSlots = new HashSet<>();
        // INNER JOIN conditions guarantee NOT NULL on join-key slots.
        // After EliminateOuterJoin converts LEFT to INNER, the JoinEdge objects in the HyperGraph
        // retain the INNER type even though EliminateNotNull removes filter-level NOT NULL predicates.
        for (JoinEdge joinEdge : queryStructInfo.getHyperGraph().getJoinEdges()) {
            if (joinEdge.getJoinType().isInnerJoin()) {
                nullRejectSlots.addAll(ExpressionUtils.inferNotNullSlots(
                        ImmutableSet.copyOf(joinEdge.getExpressions()), cascadesContext));
            }
        }
        return nullRejectSlots;
    }

    private Set<Slot> getViewBasedNullRejectSlots(Set<Slot> queryNullRejectSlots,
            SlotMapping queryToViewMapping, StructInfo queryStructInfo) {
        Set<Slot> viewBasedSlots = new HashSet<>();
        for (Slot queryNullRejectSlot : queryNullRejectSlots) {
            Expression shuttledQuerySlot = ExpressionUtils.shuttleExpressionWithLineage(
                    queryNullRejectSlot, queryStructInfo.getTopPlan());
            if (!(shuttledQuerySlot instanceof Slot)) {
                continue;
            }
            Expression viewSlot = ExpressionUtils.replace(shuttledQuerySlot,
                    queryToViewMapping.toSlotReferenceMap());
            if (viewSlot instanceof Slot) {
                viewBasedSlots.add((Slot) viewSlot);
            }
        }
        return viewBasedSlots;
    }

    private Set<Set<Slot>> getShuttledRequireNoNullableViewSlots(Set<Set<Slot>> requireNoNullableViewSlot,
            StructInfo viewStructInfo) {
        Set<Set<Slot>> shuttledRequireNoNullableViewSlot = new HashSet<>();
        for (Set<Slot> requireNullableSlots : requireNoNullableViewSlot) {
            shuttledRequireNoNullableViewSlot.add(
                    ExpressionUtils.shuttleExpressionWithLineage(new ArrayList<>(requireNullableSlots),
                                    viewStructInfo.getTopPlan()).stream()
                            .filter(Slot.class::isInstance)
                            .map(Slot.class::cast)
                            .collect(Collectors.toSet()));
        }
        return shuttledRequireNoNullableViewSlot;
    }

    private Optional<Slot> findCompensationViewSlot(Set<Slot> requiredViewSlots, Set<Slot> viewOutputSlots,
            Set<Slot> innerJoinNullRejectViewSlots) {
        Set<Slot> outputRequiredSlots = Sets.intersection(requiredViewSlots, viewOutputSlots);
        Optional<Slot> compensationViewSlot = outputRequiredSlots.stream()
                .filter(innerJoinNullRejectViewSlots::contains)
                .findFirst();
        if (compensationViewSlot.isPresent()) {
            return compensationViewSlot;
        }
        return outputRequiredSlots.stream()
                .filter(slot -> isOriginalNonNullableSlotOnInnerJoinProofTable(slot, innerJoinNullRejectViewSlots))
                .findFirst();
    }

    private boolean isOriginalNonNullableSlotOnInnerJoinProofTable(Slot slot, Set<Slot> innerJoinNullRejectViewSlots) {
        if (!(slot instanceof SlotReference)) {
            return false;
        }
        SlotReference slotReference = (SlotReference) slot;
        if (!slotReference.getOriginalColumn().map(column -> !column.isAllowNull()).orElse(!slot.nullable())) {
            return false;
        }
        Optional<TableIf> originalTable = slotReference.getOriginalTable();
        if (!originalTable.isPresent()) {
            return false;
        }
        return innerJoinNullRejectViewSlots.stream()
                .filter(SlotReference.class::isInstance)
                .map(SlotReference.class::cast)
                .map(SlotReference::getOriginalTable)
                .anyMatch(referenceTable -> referenceTable.isPresent()
                        && referenceTable.get().equals(originalTable.get()));
    }

    /**
     * Decide the match mode
     *
     * @see MatchMode
     */
    private MatchMode decideMatchMode(List<CatalogRelation> queryRelations, List<CatalogRelation> viewRelations,
            CascadesContext cascadesContext) {
        Set<TableId> queryTables = new HashSet<>();
        for (CatalogRelation catalogRelation : queryRelations) {
            queryTables.add(cascadesContext.getStatementContext().getTableId(catalogRelation.getTable()));
        }
        Set<TableId> viewTables = new HashSet<>();
        for (CatalogRelation catalogRelation : viewRelations) {
            viewTables.add(cascadesContext.getStatementContext().getTableId(catalogRelation.getTable()));
        }
        if (queryTables.equals(viewTables)) {
            return MatchMode.COMPLETE;
        }
        if (queryTables.containsAll(viewTables)) {
            return MatchMode.VIEW_PARTIAL;
        }
        if (viewTables.containsAll(queryTables)) {
            return MatchMode.QUERY_PARTIAL;
        }
        return MatchMode.NOT_MATCH;
    }

    /**
     * Check the pattern of query or materializedView is supported or not.
     */
    protected boolean checkQueryPattern(StructInfo structInfo, CascadesContext cascadesContext) {
        if (structInfo.getRelations().isEmpty()) {
            return false;
        }
        return true;
    }

    protected boolean checkMaterializationPattern(StructInfo structInfo, CascadesContext cascadesContext) {
        return checkQueryPattern(structInfo, cascadesContext);
    }

    protected void recordIfRewritten(Plan plan, MaterializationContext context, CascadesContext cascadesContext) {
        context.setSuccess(true);
        cascadesContext.getStatementContext().addMaterializationRewrittenSuccess(
                context.generateMaterializationIdentifier());
        if (plan.getGroupExpression().isPresent()) {
            context.addMatchedGroup(plan.getGroupExpression().get().getOwnerGroup().getGroupId(), true);
        }
    }

    protected boolean checkIfRewritten(Plan plan, MaterializationContext context) {
        return plan.getGroupExpression().isPresent()
                && context.alreadyRewrite(plan.getGroupExpression().get().getOwnerGroup().getGroupId());
    }

    /**
     * Whether the materialized view plan carries a cache guard in a row-set / grouping / ordering
     * affecting position: a filter or join predicate (including a mark-join conjunct), a HAVING
     * predicate, a group-by key (including the grouping-set keys of a repeat), an order-by key or a window
     * partition/order key. Such a guard means the materialized rows / groups were derived with the
     * creation session semantics, so a query in a different session can never compensate them and the
     * rewrite must be rejected regardless of which outputs the query selects.
     */
    static boolean containsCacheGuardInRowAffectingExpressions(Plan plan) {
        Map<Slot, Expression> slotProducers = slotProducers(plan);
        for (Plan node : plan.<Plan>collectToList(p -> true)) {
            List<Expression> expressions = new ArrayList<>();
            if (node instanceof LogicalFilter) {
                expressions.addAll(((LogicalFilter<?>) node).getConjuncts());
            } else if (node instanceof LogicalHaving) {
                // HAVING is a filter above the aggregation: a guard there decides which groups survive.
                expressions.addAll(((LogicalHaving<?>) node).getConjuncts());
            } else if (node instanceof LogicalJoin) {
                LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) node;
                expressions.addAll(join.getHashJoinConjuncts());
                expressions.addAll(join.getOtherJoinConjuncts());
                // A mark join conjunct evaluates to a three-valued mark that is part of the row, e.g. the
                // output of a correlated subquery, so a guarded one carries the creation-session value into
                // the materialized rows as well.
                expressions.addAll(join.getMarkJoinConjuncts());
            } else if (node instanceof LogicalAggregate) {
                expressions.addAll(((LogicalAggregate<?>) node).getGroupByExpressions());
            } else if (node instanceof LogicalRepeat) {
                // The grouping sets of a repeat own the group-by keys of every grouping, so a guarded key
                // there decides the grouping of the whole materialized result.
                ((LogicalRepeat<?>) node).getGroupingSets().forEach(expressions::addAll);
            } else if (node instanceof LogicalSort) {
                ((LogicalSort<?>) node).getOrderKeys().stream()
                        .map(OrderKey::getExpr).forEach(expressions::add);
            } else if (node instanceof LogicalTopN) {
                // A TopN orders and then truncates, so a guarded order key selects WHICH rows survive: the MV
                // picked them under its creation session, which a query in another session cannot undo. It is
                // as row-affecting as a plain sort and must be scanned as well, otherwise an MTMV whose
                // definition orders by a guarded expression (e.g. date_trunc on a timestamptz column) and
                // limits the result could be rewritten into a cross-zone query and return another row.
                ((LogicalTopN<?>) node).getOrderKeys().stream()
                        .map(OrderKey::getExpr).forEach(expressions::add);
            } else if (node instanceof LogicalWindow) {
                expressions.addAll(((LogicalWindow<?>) node).getWindowExpressions());
            }
            if (containsCacheGuard(expressions) || producesCacheGuard(expressions, slotProducers)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The expression that materializes each slot of {@code plan}. An alias output is mapped to the expression
     * it names, so a row-affecting predicate that only mentions the slot can be traced to the expression
     * producing it - possibly through several nested projects and subqueries.
     *
     * <p>The scan uses the node expressions rather than the node output: a project's output is already
     * reduced to slots, which loses the alias and with it the definition of the produced value.
     */
    private static Map<Slot, Expression> slotProducers(Plan plan) {
        Map<Slot, Expression> producers = new HashMap<>();
        for (Plan node : plan.<Plan>collectToList(p -> true)) {
            for (Expression expression : node.getExpressions()) {
                if (expression instanceof Alias) {
                    Alias alias = (Alias) expression;
                    // The first definition wins: an outer project can only re-alias a slot of an inner one,
                    // and following the outermost definition is what reaches the guarded expression.
                    producers.putIfAbsent(alias.toSlot(), alias.child());
                }
            }
        }
        return producers;
    }

    /**
     * Whether any slot of the row-affecting expressions is materialized by an expression carrying a cache
     * guard. A predicate such as {@code d = boundary} only references the slot, while the creation-session
     * semantics live in the project that computes {@code d} (e.g. a guarded date_trunc). Without following
     * that lineage the rows filtered by such a predicate would look unguarded, so a query that selects only
     * an aggregate (and hence maps no guarded scan column) could reuse the creation-session row set.
     */
    private static boolean producesCacheGuard(Collection<? extends Expression> expressions,
            Map<Slot, Expression> slotProducers) {
        Set<Slot> visited = new HashSet<>();
        List<Slot> pending = new ArrayList<>();
        for (Expression expression : expressions) {
            pending.addAll(expression.collectToSet(Slot.class::isInstance));
        }
        while (!pending.isEmpty()) {
            Slot slot = pending.remove(pending.size() - 1);
            if (!visited.add(slot)) {
                continue;
            }
            Expression producer = slotProducers.get(slot);
            if (producer == null) {
                continue;
            }
            if (containsCacheGuard(ImmutableList.of(producer))) {
                return true;
            }
            pending.addAll(producer.collectToSet(Slot.class::isInstance));
        }
        return false;
    }

    /**
     * Whether the rewritten plan consumes a cache-guarded value. The cache guard lives on the view's
     * logical output expression (e.g. Alias(SessionVarGuardExpr(date_trunc(...)))) and its key in the
     * shuttled output to MV scan mapping. The fence follows the MV scan-column lineage the rewritten plan
     * actually reads: a scan column that materializes a cache-guarded view output (e.g. mv_scan.d, the
     * creation-session day boundary) carries the creation-session materialization and must be rejected,
     * whether it is read directly or as an input of a further expression. A recomputation of the same
     * value from independent, unguarded scan columns (e.g. date_trunc(mv_scan.ts, 'day') over the raw
     * instant) is NOT rejected: it is evaluated in the current query session, so it returns exactly what
     * the direct query would compute, and a query that selects only such value shapes must keep rewriting.
     * Guards on view outputs the query does not read never reach the rewritten plan and are harmless,
     * which is what makes a projection-subset rewrite (selecting only the zone-invariant columns of a UTC
     * MV) safe.
     */
    private static boolean rewrittenPlanReadsGuardedOutput(Plan rewrittenPlan,
            MaterializationContext materializationContext) {
        if (containsCacheGuard(rewrittenPlan)) {
            // a cache guard survived into the rewritten plan, e.g. a compensated predicate that reads the
            // creation-session value directly
            return true;
        }
        Set<Slot> guardedScanSlots = guardedScanSlots(materializationContext);
        if (guardedScanSlots.isEmpty()) {
            return false;
        }
        for (Plan node : rewrittenPlan.<Plan>collectToList(p -> true)) {
            for (Expression expr : node.getExpressions()) {
                // the guard is transparent for the value it wraps, so compare its stripped form
                Set<Slot> strippedSlots = stripSessionVarGuards(expr).collectToSet(Slot.class::isInstance);
                for (Slot slot : strippedSlots) {
                    if (guardedScanSlots.contains(slot)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * The MV scan columns that materialize a cache-guarded view output, e.g. mv_scan.d for the guarded
     * output date_trunc(ts, 'day'). Reading any of them consumes the creation-session materialization.
     */
    private static Set<Slot> guardedScanSlots(MaterializationContext materializationContext) {
        ExpressionMapping shuttledExprToScanExprMapping = materializationContext.getShuttledExprToScanExprMapping();
        if (shuttledExprToScanExprMapping == null) {
            return ImmutableSet.of();
        }
        Set<Slot> guardedScanSlots = new HashSet<>();
        for (Map.Entry<Expression, Expression> entry
                : shuttledExprToScanExprMapping.getExpressionMapping().entries()) {
            Optional<SessionVarGuardExpr> guard = entry.getKey()
                    .collectFirst(SessionVarGuardExpr.class::isInstance);
            if (!guard.isPresent() || !guard.get().isCacheGuard()) {
                continue;
            }
            Set<Slot> scanSlots = entry.getValue().collectToSet(Slot.class::isInstance);
            guardedScanSlots.addAll(scanSlots);
        }
        return guardedScanSlots;
    }

    /**
     * Remove every {@link SessionVarGuardExpr} wrapper from the expression tree. The guard is a
     * transparent wrapper: it only decides the session the child was rewritten under, so the value the
     * plan computes is the stripped expression evaluated in the current session.
     */
    private static Expression stripSessionVarGuards(Expression expr) {
        return expr.rewriteDownShortCircuit(e -> e instanceof SessionVarGuardExpr
                ? ((SessionVarGuardExpr) e).child(0) : e);
    }

    /**
     * Whether the materialized view plan carries a cache guard: a {@link SessionVarGuardExpr} added by
     * MTMVCache.from for a guard family that differs between the query session and the MV creation session.
     */
    private static boolean containsCacheGuard(Plan plan) {
        for (Plan node : plan.<Plan>collectToList(p -> true)) {
            if (containsCacheGuard(node.getExpressions())) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsCacheGuard(Collection<? extends Expression> expressions) {
        for (Expression expr : expressions) {
            Optional<SessionVarGuardExpr> guard = expr.collectFirst(SessionVarGuardExpr.class::isInstance);
            if (guard.isPresent() && guard.get().isCacheGuard()) {
                return true;
            }
        }
        return false;
    }

    // check mv plan is valid or not, this can use cache for performance
    private boolean isMaterializationValid(Plan queryPlan, CascadesContext cascadesContext,
            MaterializationContext context) {
        if (!context.getStructInfo().isValid()) {
            context.recordFailReason(context.getStructInfo(),
                    "View original struct info is invalid", () -> String.format("view plan is %s",
                            context.getStructInfo().getOriginalPlan().treeString()));
            if (LOG.isDebugEnabled()) {
                LOG.debug(String.format("View struct info is invalid, mv identifier is %s,  query plan is %s,"
                                + "view plan is %s",
                        context.generateMaterializationIdentifier(), queryPlan.treeString(),
                        context.getStructInfo().getTopPlan().treeString()));
            }
            return false;
        }
        long materializationId = context.generateMaterializationIdentifier().hashCode();
        Boolean cachedCheckResult = cascadesContext.getMemo().materializationHasChecked(this.getClass(),
                materializationId);
        if (cachedCheckResult == null) {
            // need check in real time
            boolean checkResult = checkMaterializationPattern(context.getStructInfo(), cascadesContext);
            if (!checkResult) {
                context.recordFailReason(context.getStructInfo(),
                        "View struct info is invalid", () -> String.format("view plan is %s",
                                context.getStructInfo().getOriginalPlan().treeString()));
                // tmp to location question
                if (LOG.isDebugEnabled()) {
                    LOG.debug(String.format("View struct info is invalid, mv identifier is %s, query plan is %s,"
                                    + "view plan is %s",
                            context.generateMaterializationIdentifier(), queryPlan.treeString(),
                            context.getStructInfo().getTopPlan().treeString()));
                }
                cascadesContext.getMemo().recordMaterializationCheckResult(this.getClass(), materializationId,
                        false);
                return false;
            } else {
                cascadesContext.getMemo().recordMaterializationCheckResult(this.getClass(),
                        materializationId, true);
            }
        } else if (!cachedCheckResult) {
            context.recordFailReason(context.getStructInfo(),
                    "View struct info is invalid", () -> String.format("view plan is %s",
                            context.getStructInfo().getOriginalPlan().treeString()));
            if (LOG.isDebugEnabled()) {
                LOG.debug(String.format("View struct info is invalid, mv identifier is %s, query plan is %s,"
                                + "view plan is %s",
                        context.generateMaterializationIdentifier(), queryPlan.treeString(),
                        context.getStructInfo().getTopPlan().treeString()));
            }
            return false;
        }
        return true;
    }

    /**
     * Query and mv match node
     */
    protected enum MatchMode {
        /**
         * The tables in query are same to the tables in view
         */
        COMPLETE,
        /**
         * The tables in query contains all the tables in view
         */
        VIEW_PARTIAL,
        /**
         * The tables in view contains all the tables in query
         */
        QUERY_PARTIAL,
        /**
         * Except for COMPLETE and VIEW_PARTIAL and QUERY_PARTIAL
         */
        NOT_MATCH
    }

    /**
     * Try rewrite topN node
     */
    protected Plan tryRewriteTopN(LogicalTopN<Plan> queryTopNode, LogicalTopN<Plan> viewTopNode,
            SlotMapping viewToQuerySlotMapping, Plan tmpRwritePlan, StructInfo queryStructInfo,
            StructInfo viewStructInfo, MaterializationContext materializationContext, CascadesContext cascadesContext) {
        if (queryTopNode == null || viewTopNode == null) {
            materializationContext.recordFailReason(queryStructInfo,
                    "query topN rewrite fail, queryLimitNode or viewLimitNode is null",
                    () -> String.format("queryTopNode = %s,\n viewTopNode = %s,\n",
                            queryTopNode, viewTopNode));
            return null;
        }
        Pair<Long, Long> limitAndOffset = AbstractMaterializedViewLimitOrTopNRule.rewriteLimitAndOffset(
                Pair.of(queryTopNode.getLimit(), queryTopNode.getOffset()),
                Pair.of(viewTopNode.getLimit(), viewTopNode.getOffset()));
        if (limitAndOffset == null) {
            materializationContext.recordFailReason(queryStructInfo,
                    "query topN limit and offset rewrite fail, query topN is not consistent with view topN",
                    () -> String.format("query topN = %s,\n view topN = %s,\n",
                            queryTopNode.treeString(),
                            viewTopNode.treeString()));
            return null;
        }
        // check the order keys of TopN between query and view is consistent
        List<OrderKey> queryOrderKeys = queryTopNode.getOrderKeys();
        List<OrderKey> viewOrderKeys = viewTopNode.getOrderKeys();
        if (queryOrderKeys.size() > viewOrderKeys.size()) {
            materializationContext.recordFailReason(queryStructInfo,
                    "query topN order keys size is bigger than view topN order keys size",
                    () -> String.format("query topN order keys = %s,\n view topN order keys = %s,\n",
                            queryOrderKeys, viewOrderKeys));
            return null;
        }
        List<Expression> queryOrderKeysExpressions = queryOrderKeys.stream()
                .map(OrderKey::getExpr).collect(Collectors.toList());
        List<? extends Expression> queryOrderByExpressionsShuttled = ExpressionUtils.shuttleExpressionWithLineage(
                queryOrderKeysExpressions, queryStructInfo.getTopPlan());

        List<OrderKey> queryShuttledOrderKeys = new ArrayList<>();
        for (int i = 0; i < queryOrderKeys.size(); i++) {
            OrderKey queryOrderKey = queryOrderKeys.get(i);
            queryShuttledOrderKeys.add(new OrderKey(queryOrderByExpressionsShuttled.get(i), queryOrderKey.isAsc(),
                    queryOrderKey.isNullFirst()));
        }
        List<OrderKey> viewShuttledOrderKeys = new ArrayList<>();
        List<? extends Expression> viewOrderByExpressionsShuttled = ExpressionUtils.shuttleExpressionWithLineage(
                viewOrderKeys.stream().map(OrderKey::getExpr).collect(Collectors.toList()),
                viewStructInfo.getTopPlan());
        List<Expression> viewOrderByExpressionsQueryBasedSet = ExpressionUtils.replace(
                viewOrderByExpressionsShuttled.stream().map(Expression.class::cast).collect(Collectors.toList()),
                viewToQuerySlotMapping.toSlotReferenceMap());
        for (int j = 0; j < viewOrderKeys.size(); j++) {
            OrderKey viewOrderKey = viewOrderKeys.get(j);
            viewShuttledOrderKeys.add(new OrderKey(viewOrderByExpressionsQueryBasedSet.get(j), viewOrderKey.isAsc(),
                    viewOrderKey.isNullFirst()));
        }
        if (!MaterializedViewUtils.isPrefixSameFromStart(queryShuttledOrderKeys, viewShuttledOrderKeys)) {
            materializationContext.recordFailReason(queryStructInfo,
                    "view topN order key doesn't match query order key",
                    () -> String.format("queryShuttledOrderKeys = %s,\n viewShuttledOrderKeys = %s,\n",
                            queryShuttledOrderKeys, viewShuttledOrderKeys));
            return null;
        }

        // try to rewrite the order by expressions using the mv scan slot
        List<Expression> rewrittenExpressions = rewriteExpression(queryOrderKeysExpressions,
                queryStructInfo.getTopPlan(), materializationContext.shuttledExprToScanExprMapping,
                viewToQuerySlotMapping, ImmutableMap.of(), cascadesContext);
        if (rewrittenExpressions.isEmpty()) {
            materializationContext.recordFailReason(queryStructInfo,
                    "query topN order keys rewrite fail, query topN order keys is not consistent "
                            + "with view topN order keys",
                    () -> String.format("query topN order keys = %s,\n shuttledExprToScanExprMapping = %s,\n",
                            queryOrderKeysExpressions, materializationContext.shuttledExprToScanExprMapping));
            return null;
        }
        List<OrderKey> rewrittenOrderKeys = new ArrayList<>();
        for (int i = 0; i < rewrittenExpressions.size(); i++) {
            OrderKey queryOrderKey = queryOrderKeys.get(i);
            rewrittenOrderKeys.add(new OrderKey(rewrittenExpressions.get(i), queryOrderKey.isAsc(),
                    queryOrderKey.isNullFirst()));
        }
        return new LogicalTopN<>(rewrittenOrderKeys, limitAndOffset.key(), limitAndOffset.value(), tmpRwritePlan);
    }
}
