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

package org.apache.doris.nereids.spm;

import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.PlannerHook;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.cost.Cost;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.properties.SelectHint;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.expression.ExpressionRuleType;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nvl;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ShortCircuitIf;
import org.apache.doris.nereids.trees.expressions.functions.window.WindowFunction;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEProducer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.visitor.NondeterministicFunctionCollector;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.SessionVariable;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Optimizes a baseline plan in a nested statement context. Its exclusion mask adds SPM restrictions
 * to the rules disabled by the session.
 *
 * Capture temporarily disables TopN lazy materialization so the physical plan can be
 * decompiled. The original settings and outer statement context are restored, and the nested context is closed in
 * finally.
 */
public class SPMOptimizer {

    /** Explicit capture exclusions, in addition to the entire materialized view rule family. */
    static final List<RuleType> CAPTURE_EXCLUSIONS = List.of(
            // category 1: data-state sensitive.
            // simple aggregate to constant (wrong result on an empty table)
            RuleType.REWRITE_SIMPLE_AGG_TO_CONSTANT,
            // skewed JOIN salt splitting (skew pattern changes over time)
            RuleType.SALT_JOIN,
            // grouping sets decomposition (topology change, cardinality dependent)
            RuleType.DECOMPOSE_REPEAT,

            // category 1b: TYPE-changing lowerings.
            // avg(DISTINCT x) -> sum(DISTINCT CAST(x AS LARGEINT)) / count(...): the
            // LARGEINT accumulator cast is part of the lowered expression's SEMANTICS, but
            // the frozen text is re-planned for a caller whose literal may have ANOTHER type
            // (avg(DISTINCT k + 1) captured, avg(DISTINCT k + 0.25) matching): the replay
            // then casts the substituted DECIMAL to an integer first and returns a different
            // value. Keeping AVG itself leaves the coercion to the replay's own analysis.
            RuleType.AVG_DISTINCT_TO_SUM_DIV_COUNT,

            // category 2: MV rewrite (all).
            // Excluded via the whole RuleTypeClass.MATERIALIZE_VIEW family (see
            // materializedViewRuleMask), not listed here.
            //
            // category 3: table pruning + UKFK.
            RuleType.ELIMINATE_JOIN_BY_UK,              // UK constraint JOIN elimination
            RuleType.ELIMINATE_JOIN_BY_FK,              // FK constraint JOIN elimination
            RuleType.ELIMINATE_GROUP_BY_KEY,            // UKFK GROUP BY key elimination
            RuleType.ELIMINATE_GROUP_BY_KEY_BY_UNIFORM, // uniform-distribution GROUP BY key elimination
            // GROUP BY elimination to a row-wise projection on a DECLARED UNIQUE key:
            // SELECT k, SUM(v) FROM t GROUP BY k collapses to SELECT k, v FROM t once
            // DataTrait proves {k} UNIQUE+NOT NULL - a proof the DECLARED UNIQUE(k)
            // constraint feeds, and which schemaFingerprint does NOT capture (it hashes
            // only the table id + base columns). After DROP CONSTRAINT and a second row
            // with the same k the original query returns one summed row while the frozen
            // replay returns two unsummed rows. Same uniqueness family as the _KEY /
            // unlock rules above - exclude it, and the replay re-plans the aggregate
            // against the CURRENT constraint state.
            RuleType.ELIMINATE_GROUP_BY,
            // ORDER BY key elimination by a declared UNIQUE key: ORDER BY a, b LIMIT 1 can
            // collapse to ORDER BY a LIMIT 1, and the frozen SQL keeps the reduced order.
            // Dropping the UNIQUE declaration (or its backing constraint state) changes no
            // value the fingerprint hashes, so the replay may pick another row with the
            // same smallest a - exclude the rule like the other UKFK ones.
            RuleType.ELIMINATE_ORDER_BY_KEY,
            // PK/FK-derived aggregate push down below the (FK) join: the rewritten
            // topology stops being correct once the constraint state changes. The rule
            // derives its rewrite from canEliminateByFk, so dropping the constraints and
            // adding duplicate keys on the former primary side makes the original
            // aggregate above the multiplying join return one doubled group while the
            // frozen pre-aggregate replay returns duplicate undoubled rows - a wrong
            // result, not just a missed rewrite.
            RuleType.PUSH_DOWN_AGG_THROUGH_JOIN_ON_PKFK,
            // uniqueness-dependent rewrites: each fires only when DataTrait proves the
            // relevant slots UNIQUE (and NOT NULL), and that proof may come from a
            // DECLARED UNIQUE constraint - which schemaFingerprint does not capture (it
            // hashes only the table id + base columns), so dropping the declaration
            // after freezing would leave the rewrite in place:
            // AGG_SCALAR_SUBQUERY_TO_WINDOW_FUNCTION:
            //   Window(SUM(v) PARTITION BY k) -> Project(v) -> Scan(t) once t declares
            //   UNIQUE(k); after dropping the declaration and adding (k,10),(k,20) the
            //   original window returns 30,30 while the frozen replay returns 10,20;
            // PUSH_DOWN_TOP_N_DISTINCT_THROUGH_JOIN / _PROJECT_JOIN: a hard TopN
            //   pushed through the join / project retains rows justified by the
            //   declared uniqueness.
            RuleType.AGG_SCALAR_SUBQUERY_TO_WINDOW_FUNCTION,
            RuleType.PUSH_DOWN_TOP_N_DISTINCT_THROUGH_JOIN,
            RuleType.PUSH_DOWN_TOP_N_DISTINCT_THROUGH_PROJECT_JOIN,

            // category 5: structural rewrite.
            RuleType.OR_EXPANSION,                      // OR expansion into UNION
            RuleType.ELIMINATE_LIMIT,                   // LIMIT elimination
            // ELIMINATE_LIMIT is registered in the same rule class (EliminateLimit) as
            // ELIMINATE_LIMIT_ON_ONE_ROW_RELATION; excluding only the former let
            // "SELECT 1 LIMIT 1" freeze the one-row child WITHOUT its LIMIT, while the
            // sibling digest of "SELECT 1 LIMIT 0" still matched it (top-level LIMIT
            // values are deliberately ignored during matching) - the replay then
            // returned one row instead of none.
            RuleType.ELIMINATE_LIMIT_ON_ONE_ROW_RELATION,
            // two-phase LIMIT split GLOBAL(l, o) -> LOCAL(l + o, 0): the freeze keeps
            // only the UPPER limit topology, the decompiled SQL then carries both
            // phases as two query blocks, and the rewrite-time LIMIT merge (which only
            // reaches the block that has a user-tree counterpart) can never grow the
            // inner one - a captured order-free LIMIT 10 kept returning 10 rows when a
            // matching user query asked for LIMIT 20. The split is an execution
            // detail; freezing the single-phase limit keeps LIMIT... OFFSET
            // semantics (see SPMPlan2SQLBuilder.visitPhysicalLimit for the
            // collapse of already-frozen pairs).
            RuleType.SPLIT_LIMIT,

            // category 6: external sources / empty relations (data dependent).
            RuleType.ELIMINATE_JOIN_ON_EMPTYRELATION,   // empty-relation operator elimination
            RuleType.ELIMINATE_FILTER_ON_EMPTYRELATION,
            RuleType.ELIMINATE_AGG_ON_EMPTYRELATION,
            RuleType.ELIMINATE_UNION_ON_EMPTYRELATION,
            RuleType.ELIMINATE_TOPN_ON_EMPTYRELATION,
            RuleType.ELIMINATE_SORT_ON_EMPTYRELATION,
            RuleType.ELIMINATE_INTERSECTION_ON_EMPTYRELATION,
            RuleType.ELIMINATE_EXCEPT_ON_EMPTYRELATION,
            RuleType.ELIMINATE_LIMIT_ON_EMPTY_RELATION,
            RuleType.PRUNE_EMPTY_PARTITION,
            // Partition pruning freezes the CURRENT partition set: SELECT p FROM t
            // WHERE p = 99 with only p1 VALUES IN (1) prunes every partition and the
            // rule emits a LogicalEmptyRelation, which the decompiler stores as WHERE
            // FALSE. ADD PARTITION p99 + a 99 row changes no value schemaFingerprint
            // hashes (the table id and base columns are unchanged), so the same query
            // kept hitting the frozen baseline and returned zero rows instead of the
            // new row. Excluding the rule keeps the live scan +
            // filter in the captured plan; the frozen SQL carries no partition pin
            // (only a MANUAL PARTITION(...) is ever rendered), so the replay re-derives
            // the selection against the partition set of ITS time - exactly like a
            // normal query.
            RuleType.OLAP_SCAN_PARTITION_PRUNE,
            // Keep type coercion boundaries and derive branch limits from the caller's pagination at replay.
            RuleType.SUM_LITERAL_REWRITE,
            RuleType.PUSH_PROJECT_INTO_UNION,
            RuleType.MERGE_SET_OPERATION,
            RuleType.MERGE_SET_OPERATION_EXCEPT,
            RuleType.PULL_UP_JOIN_FROM_UNION_ALL,
            RuleType.PUSH_LIMIT_THROUGH_UNION,
            RuleType.PUSH_DOWN_LIMIT_DISTINCT_THROUGH_UNION,
            RuleType.PUSH_LIMIT_THROUGH_JOIN,
            RuleType.PUSH_LIMIT_THROUGH_PROJECT_JOIN,
            RuleType.PUSH_DOWN_LIMIT_DISTINCT_THROUGH_JOIN,
            RuleType.PUSH_DOWN_LIMIT_DISTINCT_THROUGH_PROJECT_JOIN,
            RuleType.PUSH_DOWN_TOP_N_THROUGH_JOIN,
            RuleType.PUSH_DOWN_TOP_N_THROUGH_PROJECT_JOIN,
            RuleType.PUSH_DOWN_TOP_N_THROUGH_UNION,
            RuleType.PUSH_DOWN_TOP_N_DISTINCT_THROUGH_UNION,
            RuleType.REWRITE_INTERSECT_TO_JOIN_WHEN_SPILL,
            RuleType.REWRITE_EXCEPT_TO_JOIN_WHEN_SPILL,
            RuleType.ELIMINATE_NULL_AWARE_LEFT_ANTI_JOIN,
            RuleType.ELIMINATE_JOIN_CONDITION);

    /**
     * Whether an SPM CAPTURE optimization is running on this thread (see
     * isCaptureInProgress): the parameterized plan of a baseline is optimized by
     * this class, and a rule that must not lose a piece of USER-VISIBLE intent while that
     * plan is turned into the frozen text (an explicit CAST over a substitutable literal)
     * consults it.
     */
    private static final ThreadLocal<Boolean> CAPTURE_IN_PROGRESS = new ThreadLocal<>();

    private SPMOptimizer() {
    }

    /**
     * Installs the REPLAY-side rule mask on a replaying statement's context: every
     * MATERIALIZED_VIEW rewrite is forbidden while the frozen plan is re-planned.
     *
     * Capture excludes the entire MV rule family (see optimize) -
     * the fingerprint therefore pins the SOURCE tables. The replay
     * is normally planned with the session's full rule set, and an MV that became
     * eligible AFTER the baseline was created (the reported case: an async MTMV over the
     * very query, built and refreshed later) then substitutes the MV's storage table for
     * the source table. The post-plan fingerprint guard
     * (SPMPlanner.verifyReplayMetadata, which pins the frozen plan's tables)
     * rejects its own replay and, with the default enable_spm_fallback=false, the
     * SELECT fails although the source table has not changed.
     *
     * The replay mask is narrower than the capture mask: it forbids
     * exactly the rules that SUBSTITUTE one table for another. The remaining
     * SPM-excluded rules are optimization opportunities that a re-plan may legally take
     * (they either keep the frozen tables - salt join, structural rewrites, predicate
     * inference - or their absence would break semantics: ELIMINATE_LIMIT turns the
     * CALLER's LIMIT 0 into an empty relation, and a full CREATE mask forbids it, which
     * replayed LIMIT 0 as one row). Rules that REMOVE a table (UK / FK join
     * elimination, aggregate-to-constant) keep their established fail-closed behavior:
     * the fingerprint mismatch surfaces through the caller's fallback policy.
     *
     * Parameter statementContext: the REPLAYING statement's context; its rule cache must not
     *                         have been computed yet (the callers install the mask before
     *                         the planner runs)
     */
    public static void installSpmReplayRuleMask(StatementContext statementContext) {
        statementContext.setSpmExcludedRules(materializedViewRuleMask());
    }

    /**
     * The replay mask: one bit per materialized-view rewrite rule
     * (RuleType.isMaterializedViewRule, so newly added MV rules are covered
     * automatically).
     *
     * Returns: the forbidden-rule mask of the whole MV family
     */
    private static BitSet materializedViewRuleMask() {
        BitSet mask = new BitSet();
        for (RuleType ruleType : RuleType.values()) {
            if (ruleType.isMaterializedViewRule()) {
                mask.set(ruleType.ordinal());
            }
        }
        return mask;
    }

    static BitSet buildSpmExcludedRuleMask() {
        BitSet mask = materializedViewRuleMask();
        for (RuleType rule : CAPTURE_EXCLUSIONS) {
            mask.set(rule.type());
        }
        return mask;
    }

    /**
     * Optimizes an already parsed logical plan with the nested statement rule mask and capture settings.
     * Parameterized marker nodes can survive into the physical plan, allowing frozen SQL to retain ids for replay
     * substitution. SPM's temporary capture settings and the outer context are restored when planning finishes
     * or fails. SET_VAR assignments remain statement-scoped and are restored by statement cleanup.
     */
    public static OptimizeResult optimize(ConnectContext ctx, LogicalPlan logicalPlan, String originSql)
            throws UserException {
        // The FUNCTION definitions the bind text resolves to, captured BEFORE the nested plan is
        // analyzed: analysis INLINES an alias-UDF body, so the frozen text keeps the OLD body
        // while a fingerprint derived afterwards would describe whatever definition the registry
        // holds then. CREATE compares this snapshot with the entries it derives (see
        // SPMPlanTreeSupport.schemaFingerprintForCreateFromLockedEntries) and refuses to certify
        // a baseline whose expansion and fingerprint disagree.
        // Fence the entire dependency scan and safety precheck, not just planning:
        // a DROP/CREATE between either registry read and the version snapshot could
        // otherwise cause the expanded body to disagree with the checked definition.
        long functionRegistryVersionBefore = SPMPlanTreeSupport.functionRegistryVersion();
        java.util.TreeSet<String> bindFunctionSnapshot =
                SPMPlanTreeSupport.bindFunctionDependencyEntries(ctx, logicalPlan);
        // Repeat the unsupported-variable check against the registry snapshot that
        // capture will certify. Actual selected alias expansions are checked during binding.
        if (SPMPlanTreeSupport.containsUnsupportedContextInAliasBodies(ctx, logicalPlan)) {
            throw new AnalysisException("SPM does not support replay-time context expressions"
                    + " that cannot be preserved inside a resolved ALIAS FUNCTION body, including"
                    + " user/session variables: " + originSql);
        }
        CaptureStatementContext statementContext = createNestedStatementContext(ctx, originSql);
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        boolean[] concreteSessionSensitiveExpression = {false};
        Set<CTEId> volatileProducers = new HashSet<>();
        Set<String> contextSignatures = new HashSet<>();
        java.util.Map<Long, List<String>> implicitTargets = new java.util.HashMap<>();
        SPMIndexPins[] indexPins = {new SPMIndexPins()};
        java.util.Map<String, Integer> contextCounts = SPMContextFunctions.counts(logicalPlan);
        statementContext.addPlannerHook(new PlannerHook() {
            @Override
            public void afterAnalyze(NereidsPlanner planner) {
                Plan analyzed = planner.getCascadesContext().getRewritePlan();
                SPMFreezeShape.checkBoundFunctions(analyzed);
                SPMPlanTreeSupport.<RuntimeException>walkPlans(analyzed, node -> {
                    if (node instanceof LogicalCTEProducer) {
                        List<Expression> functions = new ArrayList<>();
                        node.accept(NondeterministicFunctionCollector.INSTANCE, functions);
                        if (!functions.isEmpty()) {
                            volatileProducers.add(((LogicalCTEProducer<?>) node).getCteId());
                        }
                    }
                });
                indexPins[0] = SPMIndexPins.capture(logicalPlan, analyzed);
                implicitTargets.putAll(SPMImplicitTargets.collect(analyzed));
                concreteSessionSensitiveExpression[0] =
                        SPMPlanTreeSupport.containsConcreteSessionSensitiveExpression(analyzed);
                SPMPlanTreeSupport.recordPartitionNames(statementContext.getPartitionNames(), analyzed);
                // Alias bodies are opaque in capture. Their own context functions are
                // recovered when the ordinary replay expands the invocation again.
                java.util.Map<String, Integer> analyzedCounts = SPMContextFunctions.counts(analyzed);
                if (!contextCounts.isEmpty() || !analyzedCounts.isEmpty()) {
                    if (!SPMContextFunctions.preservesCalls(contextCounts, analyzed)
                            || !SPMContextFunctions.resolvesToBuiltins(analyzed)) {
                        concreteSessionSensitiveExpression[0] = true;
                    } else {
                        contextCounts.clear();
                        contextCounts.putAll(analyzedCounts);
                        contextSignatures.addAll(SPMContextFunctions.signatures(analyzed));
                    }
                }
            }
        });

        StatementContext originalCtx = ctx.getStatementContext();
        try {
            statementContext.setSpmExcludedRules(buildSpmExcludedRuleMask());
            // Install the FRESH statement context for the whole nested plan: the table
            // collector caches the SELECT tables into the ConnectContext's CURRENT
            // statement context, and collectAndLockTable then locks THAT object. When
            // the caller (StmtExecutor for a CREATE BASELINE statement) already installed
            // the outer command's context, leaving it active made collectRelation cache
            // into the outer object while lock ran on the fresh (empty) one: the nested
            // plan was optimized / decompiled WITHOUT its metadata-stability locks and
            // could race concurrent ALTER / DROP. The exact original (possibly null) is
            // restored in the finally below.
            ctx.setStatementContext(statementContext);
            // planWithLock runs preprocess (SET_VAR hint) -> analyze -> rewrite ->
            // optimize -> postProcess; distribution planning is not needed for the
            // decompiler (the physical plan already carries distribution specs).
            // The root physical plan is the RETURN value of planWithLock: the planner's
            // physicalPlan field is only assigned through the lockCallback used by
            // plan, so planner.getPhysicalPlan would be null here.
            //
            // The result becomes the FROZEN text, so the thread is marked as a CAPTURE
            // while it is produced: a rule that would erase user-visible intent the frozen
            // text must keep (an explicit CAST over a substitutable literal, see
            // SimplifyCastRule) holds back.
            boolean wasCapturing = isCaptureInProgress();
            SPMAliasCalls.Recording aliasCalls = SPMAliasCalls.record(true);
            Plan resultPlan;
            CAPTURE_IN_PROGRESS.set(true);
            try (aliasCalls) {
                resultPlan = planner.planWithLock(logicalPlan,
                        PhysicalProperties.ANY, ExplainLevel.NONE);
            } finally {
                // A nested optimization must not clear the enclosing capture's state.
                if (!wasCapturing) {
                    CAPTURE_IN_PROGRESS.remove();
                }
            }
            if (!(resultPlan instanceof PhysicalPlan)) {
                throw new AnalysisException("SPM failed to plan SQL: " + originSql);
            }
            // A duplicated UUID() cannot be made shared again when replay enables materialization.
            // Keep native planning, but only serialize the call if its WITH definition survived.
            if (!volatileProducers.isEmpty()) {
                resultPlan.foreach(node -> {
                    if (node instanceof PhysicalCTEProducer) {
                        volatileProducers.remove(((PhysicalCTEProducer<?>) node).getCteId());
                    }
                });
                if (!volatileProducers.isEmpty()) {
                    throw new AnalysisException("SPM cannot freeze an inlined non-deterministic CTE");
                }
            }
            // Keep entries hashed under the planning locks; catalog table objects can change after unlock.
            return new OptimizeResult((PhysicalPlan) resultPlan,
                    extractCost((PhysicalPlan) resultPlan),
                    statementContext.getTableFingerprints(),
                    bindFunctionSnapshot,
                    functionRegistryVersionBefore,
                    statementContext.getPartitionNames(), concreteSessionSensitiveExpression[0],
                    contextSignatures, contextCounts, implicitTargets,
                    aliasCalls.contract(), aliasCalls.ids(), indexPins[0]);
        } finally {
            ctx.setStatementContext(originalCtx);
            // The nested statement context OWNS everything the nested plan
            // registered on it - the connector scope an external (e.g. Iceberg) bind
            // installed, whose table-cache lease / tracked tables are released only by
            // close (connectorStatementScope.closeAll), plus its planner resources
            // (releasePlannerResources). Restoring the outer context above is NOT a
            // substitute: the statement's own teardown (ConnectProcessor / the
            // forwarded-request finally) later closes only the context the session
            // carries at that point, so without this close every CREATE / capture refresh
            // left the nested scope pinned for the lifetime of the FE.
            statementContext.close();
        }
    }

    /** A statement/block explicitly enabling strict casts is outside V1, even before the hint is applied. */
    static boolean isStrictCastHint(SelectHint hint) {
        return hint instanceof SelectHintSetVar && ((SelectHintSetVar) hint).getParameters()
                .entrySet().stream().anyMatch(entry -> SessionVariable.ENABLE_STRICT_CAST
                        .equalsIgnoreCase(entry.getKey()) && entry.getValue().isPresent()
                        && !Set.of("false", "0", "off").contains(entry.getValue().get().toLowerCase(Locale.ROOT)));
    }

    /** Analyzes the unparameterized bind under its own statement settings. */
    static BindAnalysis validateBindAnalysis(ConnectContext ctx, LogicalPlan bindPlan, String bindSql,
            SessionVariable bindSession) {
        StatementContext outerContext = ctx.getStatementContext();
        SessionVariable planSession = ctx.getSessionVariable();
        CaptureStatementContext validation = createNestedStatementContext(ctx, bindSql);
        try {
            ctx.setSessionVariable(bindSession);
            ctx.setStatementContext(validation);
            try (SPMAliasCalls.Recording aliases = SPMAliasCalls.record(false)) {
                Plan analyzed = new NereidsPlanner(validation)
                        .planWithLock(bindPlan, PhysicalProperties.ANY, ExplainLevel.ANALYZED_PLAN);
                return BindAnalysis.from(analyzed, aliases);
            }
        } finally {
            ctx.setSessionVariable(planSession);
            ctx.setStatementContext(outerContext);
            validation.close();
        }
    }

    record BindAnalysis(List<String> outputTypes, SPMAliasCalls.Contract aliasContract) {
        static BindAnalysis from(Plan analyzed, SPMAliasCalls.Recording aliases) {
            return new BindAnalysis(analyzed.getOutput().stream().map(slot -> slot.getDataType().toSql())
                    .collect(Collectors.toList()), aliases.contract());
        }
    }

    /**
     * Snapshot the bind contract before Rewrite, then finish ordinary planning in the same context.
     * For the substituted plan, reject a mismatch before running any rewrite on that plan.
     */
    static BindAnalysis validateReplayPlan(ConnectContext ctx, LogicalPlan plan, String sql,
            SessionVariable session, BindAnalysis expected) {
        try (SPMAliasCalls.Recording aliases = SPMAliasCalls.record(false)) {
            class BindCheck implements PlannerHook {
                private BindAnalysis result;

                @Override
                public void afterAnalyze(NereidsPlanner planner) {
                    result = BindAnalysis.from(planner.getCascadesContext().getRewritePlan(), aliases);
                    if (expected == null) {
                        return;
                    }
                    if (!expected.outputTypes().equals(result.outputTypes())) {
                        throw new org.apache.doris.nereids.exceptions.AnalysisException(
                                "SPM frozen SQL changed output types: " + expected.outputTypes()
                                        + " -> " + result.outputTypes());
                    }
                    if (!SPMAliasCalls.matches(sql, expected.aliasContract(), result.aliasContract())) {
                        throw new org.apache.doris.nereids.exceptions.AnalysisException(
                                "SPM frozen SQL changed ALIAS binding contract");
                    }
                }
            }

            BindCheck check = new BindCheck();
            validatePlan(ctx, plan, sql, session, expected != null, check);
            return check.result;
        }
    }

    static void validatePlan(ConnectContext ctx, LogicalPlan plan, String sql, SessionVariable session) {
        validatePlan(ctx, plan, sql, session, false);
    }

    private static void validatePlan(ConnectContext ctx, LogicalPlan plan, String sql, SessionVariable session,
            boolean frozenReplay, PlannerHook... hooks) {
        StatementContext outer = ctx.getStatementContext();
        SessionVariable previous = ctx.getSessionVariable();
        CaptureStatementContext nested = createNestedStatementContext(ctx, sql);
        try {
            ctx.setSessionVariable(session);
            ctx.setStatementContext(nested);
            if (frozenReplay) {
                installSpmReplayRuleMask(nested);
            }
            for (PlannerHook hook : hooks) {
                nested.addPlannerHook(hook);
            }
            new NereidsPlanner(nested).planWithLock(plan, PhysicalProperties.ANY, ExplainLevel.NONE);
        } finally {
            ctx.setStatementContext(outer);
            ctx.setSessionVariable(previous);
            nested.close();
        }
    }

    /**
     * Creates the nested statement context of one baseline-plan optimization. The context
     * is closed in the caller's finally.
     */
    private static CaptureStatementContext createNestedStatementContext(ConnectContext ctx,
            String originSql) {
        CaptureStatementContext nested = new CaptureStatementContext(ctx, originSql);
        // The plan tree handed to optimize was PARSED under the caller's statement context, and
        // parsing already allocates ExprIds: LogicalPlanBuilder builds a BOUND Alias for a literal
        // select item (SELECT 7 AS b), so such an item carries an id from the OUTER generator.
        // A nested context starts its own generators at 0, so the scan columns bound below get the
        // SAME small ids, and because SlotReference.equals / hashCode compare only the exprId,
        // every Map<Slot, Expression> substitution (projection merging / column pruning) then
        // conflates the derived constant column with a real one: SELECT k,... FROM
        // (SELECT k, 7 AS b FROM t) x froze as SELECT _spm_const_var(1) AS k,... and replayed
        // the CONSTANT for every k. Continuing the generators keeps every id this statement
        // allocates above the ids the swapped-in tree already carries.
        StatementContext outer = ctx.getStatementContext();
        if (outer != null && outer != nested) {
            nested.continueIdGeneratorsFrom(outer);
        }
        return nested;
    }

    /**
     * Reads the root group cost for PhysicalProperties.ANY, returning zero when unavailable or when lookup fails.
     * For parameterized plans the estimate uses marker expressions and is a relative candidate-ranking input,
     * rather than a measurement of a concrete query execution.
     */
    private static double extractCost(PhysicalPlan physicalPlan) {
        try {
            if (physicalPlan.getGroupExpression().isPresent()) {
                GroupExpression groupExpression = physicalPlan.getGroupExpression().get();
                Cost cost = groupExpression.getCostValueByProperties(PhysicalProperties.ANY);
                if (cost != null) {
                    return cost.getValue();
                }
            }
        } catch (RuntimeException e) {
            // cost is best-effort; fall through to 0
        }
        return 0;
    }

    /**
     * Result of an SPM-mode optimization: the best physical plan and its estimated cost.
     */
    public static class OptimizeResult {
        private final PhysicalPlan physicalPlan;
        private final double cost;
        private final boolean concreteSessionSensitiveExpression;
        private final Set<String> contextSignatures;
        private final java.util.Map<String, Integer> contextCounts;
        /**
         * Table fingerprint entries hashed WHILE the planning locks were held (see
         * CaptureStatementContext): lower-case bare / db-qualified /
         * catalog-qualified table name to the entry. The TableIf objects are MUTABLE in
         * place, so a fingerprint computed after optimize returned could pair the frozen
         * output slots with a NEWER schema.
         */
        private final java.util.Map<String, String> tableFingerprints;

        /**
         * The FUNCTION dependency entries the bind text resolved to BEFORE the nested plan was
         * analyzed (see SPMPlanTreeSupport.bindFunctionDependencyEntries), or null when the
         * caller did not capture one.
         *
         * Analysis inlines an alias-UDF body, so the frozen text is a snapshot of the
         * definition that was live at expansion time while the CREATE fingerprint derives its
         * function entries from the LIVE registry afterwards. A redefinition inside that window
         * made both checks pass with a body the registry no longer holds, and the replay
         * returned the OLD implementation's result. The snapshot lets CREATE
         * prove the two agree.
         */
        private final java.util.Set<String> bindFunctionDependencies;

        private final java.util.Map<Long, List<String>> implicitTargets;
        private final SPMAliasCalls.Contract aliasContract;
        private final Set<Long> aliasIds;
        private final SPMIndexPins indexPins;

        /**
         * The registry's UDF-definition version read together with the snapshot above, or null
         * when the caller recorded none (see
         * SPMPlanTreeSupport.schemaFingerprintForCreateFromLockedEntries).
         */
        private final Long functionRegistryVersion;

        /**
         * The names of explicitly pinned OLAP partitions, snapshotted WHILE the
         * planning locks were held: table id to partition id to name. The frozen
         * PARTITION(...) clause names partitions by id, and the renderer runs AFTER
         * optimize released the locks - a RENAME PARTITION in that window made it emit
         * the NEW name while the stored bind text still said the old one, so a later caller
         * pinning the old name (on another partition) matched the bind and replayed the renamed
         * one.
         */
        private final java.util.Map<Long, java.util.Map<Long, SPMPlanTreeSupport.PartitionPin>> partitionNames;

        /**
         * The full result including the under-lock PARTITION NAMES (see the field javadoc).
         *
         * Parameter physicalPlan: the optimized physical plan
         * Parameter cost: its estimated cost
         * Parameter tableFingerprints: the under-lock table fingerprint entries
         * Parameter bindFunctionDependencies: the pre-analysis function entries, or null
         * Parameter functionRegistryVersion: the pre-analysis UDF registry version, or null
         * Parameter partitionNames: table id to partition id to the ADMITTED name
         * Parameter concreteSessionSensitiveExpression: whether a concrete expression can fold using session settings
         */
        public OptimizeResult(PhysicalPlan physicalPlan, double cost,
                java.util.Map<String, String> tableFingerprints,
                java.util.Set<String> bindFunctionDependencies,
                Long functionRegistryVersion,
                java.util.Map<Long, java.util.Map<Long, SPMPlanTreeSupport.PartitionPin>> partitionNames,
                boolean concreteSessionSensitiveExpression, Set<String> contextSignatures,
                java.util.Map<String, Integer> contextCounts, java.util.Map<Long, List<String>> implicitTargets,
                SPMAliasCalls.Contract aliasContract, Set<Long> aliasIds, SPMIndexPins indexPins) {
            this.indexPins = indexPins;
            this.aliasContract = aliasContract;
            this.aliasIds = Set.copyOf(aliasIds);
            this.implicitTargets = java.util.Map.copyOf(implicitTargets);
            this.contextCounts = java.util.Map.copyOf(contextCounts);
            this.contextSignatures = Set.copyOf(contextSignatures);
            this.physicalPlan = physicalPlan;
            this.cost = cost;
            this.concreteSessionSensitiveExpression = concreteSessionSensitiveExpression;
            this.tableFingerprints = tableFingerprints;
            this.bindFunctionDependencies = bindFunctionDependencies;
            this.functionRegistryVersion = functionRegistryVersion;
            this.partitionNames = partitionNames;
        }

        public SPMIndexPins getIndexPins() {
            return indexPins;
        }

        SPMAliasCalls.Contract getAliasContract() {
            return aliasContract;
        }

        Set<Long> getAliasIds() {
            return aliasIds;
        }

        public java.util.Map<Long, List<String>> getImplicitTargets() {
            return implicitTargets;
        }

        public PhysicalPlan getPhysicalPlan() {
            return physicalPlan;
        }

        java.util.Map<String, Integer> getContextCounts() {
            return contextCounts;
        }

        Set<String> getContextSignatures() {
            return contextSignatures;
        }

        public boolean hasConcreteSessionSensitiveExpression() {
            return concreteSessionSensitiveExpression;
        }

        /** The under-lock partition-name snapshot (see the field javadoc). */
        public java.util.Map<Long, java.util.Map<Long, SPMPlanTreeSupport.PartitionPin>> getPartitionNames() {
            return partitionNames;
        }

        public double getCost() {
            return cost;
        }

        /**
         * The table fingerprint entries hashed under the planning locks (see the field
         * javadoc).
         *
         * Returns: lowercase table name to the fingerprint entry
         */
        public java.util.Map<String, String> getTableFingerprints() {
            return tableFingerprints;
        }

        /**
         * The FUNCTION dependency entries captured before the nested plan was analyzed (see the
         * field javadoc), or null when the capture recorded none.
         *
         * Returns: the bind-side function entries captured at expansion time
         */
        public java.util.Set<String> getBindFunctionDependencies() {
            return bindFunctionDependencies;
        }

        /**
         * The UDF registry version read before analysis, after the function entry snapshot (see
         * the field javadoc), or null when the capture recorded none.
         *
         * Returns: the pre-analysis UDF version
         */
        public Long getFunctionRegistryVersion() {
            return functionRegistryVersion;
        }
    }

    /**
     * Nested capture context for planning-time metadata. Initial relation lookup only resolves tables;
     * fingerprint entries are recorded once after locking, with late relations locked before capture.
     * The analyze hook records the explicitly bound partition IDs separately.
     */
    private static final class CaptureStatementContext extends StatementContext {
        private final java.util.Map<String, String> tableFingerprints =
                new java.util.concurrent.ConcurrentHashMap<>();
        private final java.util.Map<org.apache.doris.catalog.TableIf, String> capturedTables =
                new java.util.IdentityHashMap<>();
        private boolean planningLocked;

        /** Explicitly bound partition IDs only, recorded by the afterAnalyze hook. */
        private final java.util.Map<Long, java.util.Map<Long, SPMPlanTreeSupport.PartitionPin>> partitionNames =
                new java.util.HashMap<>();

        CaptureStatementContext(ConnectContext ctx, String originSql) {
            super(ctx, new OriginStatement(originSql, 0));
        }

        @Override
        public org.apache.doris.catalog.TableIf getAndCacheTable(List<String> tableQualifier,
                TableFrom tableFrom,
                java.util.Optional<org.apache.doris.nereids.analyzer.UnboundRelation> unboundRelation) {
            org.apache.doris.catalog.TableIf table =
                    super.getAndCacheTable(tableQualifier, tableFrom, unboundRelation);
            if (planningLocked) {
                if (!capturedTables.containsKey(table)) {
                    // The initial ordered lock acquisition cannot cover a table first
                    // resolved during analysis. Do not wait out of lock order; fail the
                    // capture if a concurrent writer already owns the late table.
                    lockTableForPlanning(table, 0, java.util.concurrent.TimeUnit.MILLISECONDS);
                }
                SPMPlanTreeSupport.recordTableFingerprint(tableFingerprints, table, tableQualifier, capturedTables);
            }
            return table;
        }

        /** CollectRelation only resolves tables. Capture metadata once after acquiring the planning locks. */
        @Override
        public synchronized void lock() {
            if (!planningLocked) {
                capturedTables.clear();
                tableFingerprints.clear();
                super.lock();
                planningLocked = true;
                getTables().forEach((qualifier, table) ->
                        SPMPlanTreeSupport.recordTableFingerprint(tableFingerprints, table, qualifier, capturedTables));
            }
        }

        @Override
        public synchronized void releasePlannerResources() {
            planningLocked = false;
            super.releasePlannerResources();
        }

        java.util.Map<String, String> getTableFingerprints() {
            return tableFingerprints;
        }

        java.util.Map<Long, java.util.Map<Long, SPMPlanTreeSupport.PartitionPin>> getPartitionNames() {
            return partitionNames;
        }
    }

    /**
     * Run the builtin's normal argument checks on the creation values. Only the validator sees
     * this view, so optimizations cannot replace a marker with its creation value.
     */
    public static Expression forLegalityCheck(Expression expression) {
        if (expression instanceof BoundFunction && isCaptureInProgress()) {
            return SpmConstVar.forConstantCheck(expression);
        }
        return expression;
    }

    /** Window checks after rewrite require literals, including folded offsets such as CAST(1 AS BIGINT). */
    public static Expression forPostRewriteCheck(Expression expression) {
        Expression checked = forLegalityCheck(expression);
        if (checked != expression && checked instanceof WindowFunction) {
            return checked.withChildren((arg, index) -> arg == expression.child(index)
                    ? arg : ExpressionUtils.foldConstantArgument(arg));
        }
        return checked;
    }

    /** Combine capture-only expression exclusions with the existing session mask without mutating it. */
    public static BitSet freezeExpressionRuleMask(BitSet disabledRules) {
        if (!isCaptureInProgress()) {
            return disabledRules;
        }
        BitSet mask = (BitSet) disabledRules.clone();
        mask.set(ExpressionRuleType.SIMPLIFY_COMPARISON_PREDICATE.type());
        mask.set(ExpressionRuleType.SIMPLIFY_ARITHMETIC.type());
        mask.set(ExpressionRuleType.SIMPLIFY_ARITHMETIC_COMPARISON.type());
        mask.set(ExpressionRuleType.SIMPLIFY_CONDITIONAL_FUNCTION.type());
        // Even a non-nullable capture comparison can become nullable after rebind
        // (e.g. COALESCE(1, k) versus COALESCE('bad', k) compared to an INT).
        mask.set(ExpressionRuleType.NULL_SAFE_EQUAL_TO_EQUAL.type());
        // An IN list shares one common type; splitting or narrowing it during capture
        // would re-infer types independently after caller substitution.
        mask.set(ExpressionRuleType.IN_PREDICATE_EXTRACT_NON_CONSTANT.type());
        mask.set(ExpressionRuleType.SIMPLIFY_IN_PREDICATE.type());
        mask.set(ExpressionRuleType.SIMPLIFY_EQUAL_BOOLEAN_LITERAL.type());
        mask.set(ExpressionRuleType.STRING_EMPTY_TO_LENGTH.type());
        mask.set(ExpressionRuleType.DATE_FUNCTION_REWRITE.type());
        mask.set(ExpressionRuleType.ARRAY_CONTAIN_TO_ARRAY_OVERLAP.type());
        mask.set(ExpressionRuleType.CASE_WHEN_TO_COMPOUND_PREDICATE.type());
        mask.set(ExpressionRuleType.IF_TO_COMPOUND_PREDICATE.type());
        mask.set(ExpressionRuleType.SIMPLIFY_RANGE.type());
        mask.set(ExpressionRuleType.CONCATWS_MULTI_ARRAY_TO_ONE.type());
        mask.set(ExpressionRuleType.MEDIAN_CONVERT.type());
        mask.set(ExpressionRuleType.IN_PREDICATE_TO_EQUAL_TO.type());
        mask.set(ExpressionRuleType.SIMPLIFY_CAST.type());
        return mask;
    }

    /** Keep the inputs that determine a conditional expression's common result type. */
    public static boolean shouldPreserveConditionalStructure(Expression expression) {
        return isCaptureInProgress()
                && (expression instanceof If || expression instanceof ShortCircuitIf
                        || expression instanceof CaseWhen || expression instanceof Nvl
                        || expression instanceof Coalesce);
    }

    /** Called by the actual alias builder before binding its body (including nested aliases). */
    public static void recordAliasExpansion(Expression body) {
        if (!isCaptureInProgress()) {
            return;
        }
        if (SPMPlanTreeSupport.containsUnsupportedCreatorContextExpression(body)) {
            throw new org.apache.doris.nereids.exceptions.AnalysisException(
                    "SPM does not support replay-time context expressions"
                            + " that cannot be preserved inside a resolved ALIAS FUNCTION body,"
                            + " including user/session variables");
        }
    }

    /**
     * Whether the current thread is optimizing a BASELINE CAPTURE plan (see
     * SPMOptimizer.optimize): SimplifyCastRule keeps an EXPLICIT cast that it would
     * otherwise discard as redundant, because the placeholder it wraps reports the
     * CAPTURED literal's type - eliminating the conversion froze a plan that silently
     * dropped the user's cast, and a matching query whose literal has a WIDER type then
     * substituted it without any conversion.
     *
     * Returns: true only during parameterized capture, never during ordinary replay validation
     */
    public static boolean isCaptureInProgress() {
        return Boolean.TRUE.equals(CAPTURE_IN_PROGRESS.get());
    }
}
