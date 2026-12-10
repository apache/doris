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

package org.apache.doris.mtmv;

import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.jobs.executor.Rewriter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.analysis.SessionVarGuardRewriter;
import org.apache.doris.nereids.rules.exploration.mv.MaterializationContext;
import org.apache.doris.nereids.rules.exploration.mv.MaterializedViewUtils;
import org.apache.doris.nereids.rules.exploration.mv.StructInfo;
import org.apache.doris.nereids.rules.rewrite.EliminateSort;
import org.apache.doris.nereids.rules.rewrite.MergeProjectable;
import org.apache.doris.nereids.rules.rewrite.PullUpPredicates;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCheckPolicy;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContextUtil;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.statistics.model.Statistics;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

/**
 * The cache for materialized view cache
 */
public class MTMVCache {

    public static final Logger LOG = LogManager.getLogger(MTMVCache.class);

    // The materialized view plan which should be optimized by the same rules to query
    // and will remove top sink and unused sort
    private final Pair<Plan, StructInfo> allRulesRewrittenPlanAndStructInfo;
    // The original rewritten plan of mv def sql
    private final Plan originalFinalPlan;
    private final Statistics statistics;
    private final List<Pair<Plan, StructInfo>> partRulesRewrittenPlanAndStructInfos;
    // Guarantees expressed only in the definition's output slots, including session-variable guards.
    private final Set<Expression> outputPredicates;

    public MTMVCache(Pair<Plan, StructInfo> allRulesRewrittenPlanAndStructInfo, Plan originalFinalPlan,
            Statistics statistics, List<Pair<Plan, StructInfo>> partRulesRewrittenPlanAndStructInfos,
            Set<Expression> outputPredicates) {
        this.allRulesRewrittenPlanAndStructInfo = allRulesRewrittenPlanAndStructInfo;
        this.originalFinalPlan = originalFinalPlan;
        this.statistics = statistics;
        this.partRulesRewrittenPlanAndStructInfos = partRulesRewrittenPlanAndStructInfos;
        this.outputPredicates = ImmutableSet.copyOf(outputPredicates);
    }

    public Pair<Plan, StructInfo> getAllRulesRewrittenPlanAndStructInfo() {
        return allRulesRewrittenPlanAndStructInfo;
    }

    public Plan getOriginalFinalPlan() {
        return originalFinalPlan;
    }

    public Set<Expression> getOutputPredicates() {
        return outputPredicates;
    }

    /** Keep the definition plan without claiming that its predicates hold for stored rows. */
    public MTMVCache withoutOutputPredicates() {
        return new MTMVCache(allRulesRewrittenPlanAndStructInfo, originalFinalPlan,
                statistics, partRulesRewrittenPlanAndStructInfos, ImmutableSet.of());
    }

    public Statistics getStatistics() {
        return statistics;
    }

    public List<Pair<Plan, StructInfo>> getPartRulesRewrittenPlanAndStructInfos() {
        return partRulesRewrittenPlanAndStructInfos;
    }

    /**
     * @param defSql the def sql of materialization
     * @param createCacheContext should create new createCacheContext use MTMVPlanUtil createMTMVContext
     *         or createBasicMvContext
     * @param needCost the plan from def sql should calc cost or not
     * @param needLock should lock when create mtmv cache
     * @param currentContext current context, after create cache,should setThreadLocalInfo
     * @param guardMask which session-variable dependency families must be guarded (see
     *         {@link SessionVarGuardRewriter#GUARD_TIME_ZONE} and {@link SessionVarGuardRewriter#GUARD_OTHER})
     */
    public static MTMVCache from(String defSql,
            ConnectContext createCacheContext,
            boolean needCost, boolean needLock,
            ConnectContext currentContext,
            int guardMask) throws AnalysisException {
        return from(defSql, createCacheContext, needCost, needLock, currentContext, guardMask, false);
    }

    /**
     * Return null if a legacy SQL definition cannot be proven independent of the unknown creation zone.
     * The proof must start before analysis or constant folding can erase a dependency.
     */
    public static MTMVCache from(String defSql,
            ConnectContext createCacheContext,
            boolean needCost, boolean needLock,
            ConnectContext currentContext,
            int guardMask, boolean requireZoneIndependent) throws AnalysisException {
        StatementContext mvSqlStatementContext = new StatementContext(createCacheContext,
                new OriginStatement(defSql, 0));
        if (!needLock) {
            mvSqlStatementContext.setNeedLockTables(false);
        }
        if (mvSqlStatementContext.getConnectContext().getStatementContext() == null) {
            mvSqlStatementContext.getConnectContext().setStatementContext(mvSqlStatementContext);
        }
        createCacheContext.getStatementContext().setForceRecordTmpPlan(true);
        mvSqlStatementContext.setForceRecordTmpPlan(true);
        boolean originalRewriteFlag = createCacheContext.getSessionVariable().enableMaterializedViewRewrite;
        createCacheContext.getSessionVariable().enableMaterializedViewRewrite = false;
        try {
            LogicalPlan unboundMvPlan = new NereidsParser().parseSingle(defSql);
            if (requireZoneIndependent && !isSimpleZoneIndependentPlan(unboundMvPlan, false)) {
                return null;
            }
            NereidsPlanner planner = new NereidsPlanner(mvSqlStatementContext);
            // Can not convert to table sink, because use the same column from different table when self join
            // the out slot is wrong
            if (needCost || requireZoneIndependent) {
                // MV rewrite needs cost for choosing an MV; the legacy proof also needs the analyzed plan.
                planner.planWithLock(unboundMvPlan, PhysicalProperties.ANY, ExplainLevel.ALL_PLAN);
            } else {
                // No need cost for performance
                planner.planWithLock(unboundMvPlan, PhysicalProperties.ANY, ExplainLevel.REWRITTEN_PLAN);
            }
            // The raw SQL may refer to a view or an MV, or resolve a function differently from its name.
            // Verify the actual tables and analyzed expressions as well; a folded view definition is
            // not evidence about the zone in which its old rows were materialized.
            if (requireZoneIndependent
                    && (mvSqlStatementContext.getTables().isEmpty()
                            || mvSqlStatementContext.getTables().values().stream()
                                    .anyMatch(table -> table.getType() != TableType.OLAP)
                            || mvSqlStatementContext.hasAliasUdf()
                            || !isSimpleZoneIndependentPlan(planner.getAnalyzedPlan(), true))) {
                return null;
            }
            CascadesContext cascadesContext = planner.getCascadesContext();
            Plan rewritePlan = cascadesContext.getRewritePlan();

            // Only add SessionVarGuardExpr for the families selected by guardMask. The mask comes from the
            // query session that first needs this cache; the guard content is independent of the session the
            // cache is generated in, so a cache built in the creation zone (background refresh) still carries
            // the guards and stays effective for a cross-zone query.
            Optional<SessionVarGuardRewriter> exprRewriter = guardMask == SessionVarGuardRewriter.GUARD_NONE
                    ? Optional.empty()
                    : Optional.of(new SessionVarGuardRewriter(
                    ConnectContextUtil.getAffectQueryResultInPlanVariables(createCacheContext),
                    guardMask, cascadesContext));
            Plan addGuardRewritePlan = exprRewriter
                    .map(rewriter -> SessionVarGuardRewriter.rewritePlanTree(rewriter, rewritePlan))
                    .orElse(rewritePlan);
            Pair<Plan, StructInfo> finalPlanStructInfoPair = constructPlanAndStructInfo(
                    addGuardRewritePlan, cascadesContext);
            // Analysis records nondeterministic functions before constant folding erases their origin.
            // Replanning current_date(), for example, cannot establish a guarantee about rows stored
            // by an earlier refresh. Do not export output guarantees from such a definition.
            // Alias UDF definitions can also change between refresh and cache reconstruction,
            // even when the expanded function body is deterministic.
            // A lower MV may have refreshed since this MV's rows were stored. Derive guarantees
            // from this definition alone, without importing the lower MV's current output facts.
            Set<Expression> outputPredicates = (cascadesContext.getStatementContext().hasNondeterministic()
                    || cascadesContext.getStatementContext().hasAliasUdf())
                    ? ImmutableSet.of()
                    : finalPlanStructInfoPair.key().accept(new PullUpPredicates(true, cascadesContext), null).stream()
                            .filter(predicate -> !predicate.containsVolatileExpression())
                            .collect(ImmutableSet.toImmutableSet());
            List<Pair<Plan, StructInfo>> tmpPlanUsedForRewrite = new ArrayList<>();
            for (Plan plan : cascadesContext.getStatementContext().getTmpPlanForMvRewrite()) {
                Plan addGuardplan = exprRewriter
                        .map(rewriter -> SessionVarGuardRewriter.rewritePlanTree(rewriter, plan))
                        .orElse(plan);
                tmpPlanUsedForRewrite.add(constructPlanAndStructInfo(addGuardplan, cascadesContext));
            }
            return new MTMVCache(finalPlanStructInfoPair, addGuardRewritePlan, needCost
                    ? cascadesContext.getMemo().getRoot().getStatistics() : null, tmpPlanUsedForRewrite,
                    outputPredicates);
        } finally {
            createCacheContext.getStatementContext().setForceRecordTmpPlan(false);
            mvSqlStatementContext.setForceRecordTmpPlan(false);
            createCacheContext.getSessionVariable().enableMaterializedViewRewrite = originalRewriteFlag;
            if (currentContext != null) {
                currentContext.setThreadLocalInfo();
            }
        }
    }

    // A positive, deliberately narrow proof for legacy metadata: ordinary native-table projections
    // and simple grouped aggregates. Reject arbitrary expressions, predicates, hints, expression subqueries,
    // and temporal literals (including typed TIMESTAMP literals already converted by the parser).
    // Extending this whitelist requires accounting for both parse-time and analysis-time semantics.
    private static boolean isSimpleZoneIndependentPlan(Plan plan, boolean bound) {
        if (plan instanceof UnboundRelation) {
            UnboundRelation relation = (UnboundRelation) plan;
            return !bound && relation.getHints().isEmpty() && !relation.getTableSample().isPresent()
                    && !relation.getTableSnapshot().isPresent() && !relation.getIndexName().isPresent()
                    && relation.getScanParams() == null;
        }
        // The parser wraps every table reference in this expression-free node. The analysis
        // check below requires the expanded plan itself to pass the whitelist.
        if (plan instanceof LogicalCheckPolicy) {
            return !bound && isSimpleZoneIndependentPlan(plan.child(0), false);
        }
        if (plan instanceof LogicalOlapScan) {
            return bound && ((LogicalOlapScan) plan).getTable().getType() == TableType.OLAP;
        }
        if (!(plan instanceof UnboundResultSink || plan instanceof LogicalResultSink
                || plan instanceof LogicalProject || plan instanceof LogicalAggregate
                || plan instanceof LogicalSubQueryAlias)) {
            return false;
        }
        if (plan instanceof LogicalAggregate) {
            LogicalAggregate<?> aggregate = (LogicalAggregate<?>) plan;
            if (aggregate.getSourceRepeat().isPresent() || aggregate.getPartitionExpressions().isPresent()) {
                return false;
            }
        }
        return plan.getExpressions().stream().allMatch(expr -> isSimpleZoneIndependentExpr(expr, bound))
                && plan.children().stream().allMatch(child -> isSimpleZoneIndependentPlan(child, bound));
    }

    private static boolean isSimpleZoneIndependentExpr(Expression expr, boolean bound) {
        if (expr instanceof UnboundStar) {
            // REPLACE expressions are stored separately, not in the star's expression children.
            // Do not let a dependency hidden there be folded away during binding.
            return !bound && ((UnboundStar) expr).getReplacedAlias().isEmpty();
        }
        if (expr instanceof UnboundFunction && !bound) {
            UnboundFunction function = (UnboundFunction) expr;
            if (function.getDbName() != null
                    || !ImmutableSet.of("count", "sum", "min", "max")
                            .contains(function.getName().toLowerCase(Locale.ROOT))) {
                return false;
            }
        } else if (expr instanceof Cast && bound) {
            if (!expr.getDataType().isIntegralType() || !expr.child(0).getDataType().isIntegralType()) {
                return false;
            }
        } else if (!(expr instanceof UnboundSlot || expr instanceof UnboundAlias
                || expr instanceof SlotReference || expr instanceof Alias || expr instanceof IntegerLikeLiteral
                || expr instanceof Count || expr instanceof Sum || expr instanceof Min || expr instanceof Max)) {
            return false;
        }
        return expr.children().stream().allMatch(child -> isSimpleZoneIndependentExpr(child, bound));
    }

    // Eliminate result sink because sink operator is useless in query rewrite by materialized view
    // and the top sort can also be removed
    private static Pair<Plan, StructInfo> constructPlanAndStructInfo(Plan plan, CascadesContext cascadesContext) {
        Plan mvPlan = plan.accept(new DefaultPlanRewriter<Object>() {
            @Override
            public Plan visitLogicalResultSink(LogicalResultSink<? extends Plan> logicalResultSink,
                    Object context) {
                return new LogicalProject(logicalResultSink.getOutput(),
                        false, logicalResultSink.children());
            }
        }, null);
        // Optimize by rules to remove top sort
        mvPlan = MaterializedViewUtils.rewriteByRules(cascadesContext, childContext -> {
            Rewriter.getCteChildrenRewriter(childContext, ImmutableList.of(
                    Rewriter.custom(RuleType.ELIMINATE_SORT, EliminateSort::new),
                    Rewriter.bottomUp(new MergeProjectable()))).execute();
            return childContext.getRewritePlan();
        }, mvPlan, plan, false);
        // Construct structInfo once for use later
        Optional<StructInfo> structInfoOptional = MaterializationContext.constructStructInfo(mvPlan, plan,
                cascadesContext);
        return Pair.of(mvPlan, structInfoOptional.orElse(null));
    }
}
