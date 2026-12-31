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
import org.apache.doris.common.Pair;
import org.apache.doris.common.QueryTimeoutException;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.SelectHintUseMv;
import org.apache.doris.nereids.rules.expression.ExpressionRuleType;
import org.apache.doris.nereids.spm.builder.SPMPlan2SQLBuilder;
import org.apache.doris.nereids.spm.manager.BaselineManager;
import org.apache.doris.nereids.spm.manager.SessionBaselineStore;
import org.apache.doris.nereids.spm.matcher.SPMFrozenTreeReplacer;
import org.apache.doris.nereids.spm.placeholder.SPMPlaceholderBuilder;
import org.apache.doris.nereids.spm.placeholder.SpmConstList;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalUnion;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.VariableMgr;

import com.google.common.collect.Iterables;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Creates baseline metadata and attempts query replay. Creation parameterizes supported literal positions in bind
 * and plan trees together and stores the decompiled SQL only after a successful replay with the creation values.
 *
 * SESSION candidates are resolved before opening the GLOBAL candidate store.
 * Replay uses a structural hash, exact canonical digest and tree comparison to select candidates and collect
 * replacements. Replay substitutes them into the validated frozen SQL. Output labels, row
 * limits, ordering and metadata are checked before the caller plans the returned unbound tree. No usable match
 * returns null so the caller can plan the original query.
 */
public class SPMPlanner {

    private static final Logger LOG = LogManager.getLogger(SPMPlanner.class);
    private static final String FREEZE_V1_PREFIX = "/* SPM_FREEZE_V1 */ ";

    /** Id of the baseline used by the last successful rewrite (-1 when none). */
    private long usedBaselineId = -1;

    /**
     * The matched baseline OBJECT (see verifyReplayMetadata): the post-plan
     * validation must keep the fingerprint of the SAME incarnation the match used, so a
     * concurrent DROP / refresh cannot make it silently skip the check.
     */
    private BaselinePlan usedBaseline;

    /**
     * Returns the id of the baseline used by the last successful rewrite.
     *
     * Returns: the baseline id, or -1 when the last rewrite did not hit a baseline
     */
    public long getUsedBaselineId() {
        return usedBaselineId;
    }

    /** The matched baseline object (see verifyReplayMetadata). */
    public BaselinePlan getUsedBaseline() {
        return usedBaseline;
    }

    // query rewrite (called from StmtExecutor / EXPLAIN).

    /**
     * Finds SESSION candidates before GLOBAL candidates and attempts replay using extracted marker values. Returns
     * a usable unbound plan with caller labels, limits and SET_VAR hints, or null if no candidate can be used. The
     * epoch-millisecond deadline is checked before matching each candidate; it is not a hard interruption of
     * parsing, matching or substitution.
     */
    public LogicalPlan tryRewritePlan(LogicalPlan userPlan, long deadline) {
        if (System.currentTimeMillis() > deadline) {
            LOG.info("SPM tryRewritePlan: timeout before matching, degrade to the original plan");
            return null;
        }
        ConnectContext ctx = ConnectContext.get();
        if (ctx != null) {
            SessionVariable session = ctx.getSessionVariable();
            // Group IDs and plan ranks refer to the caller's memo. Replaying a different tree
            // can satisfy a selection that would fail on the original query.
            if (session.enableStrictCast || session.getNthOptimizedPlan() > 1
                    || !session.getRequiredGroupIds().isEmpty()) {
                return null;
            }
        }
        SessionBaselineStore sessionStore = ctx == null ? null : ctx.getSessionBaselineStore();
        // Fast path: with no baseline anywhere (global or session) there is nothing to
        // match, so skip the whole-tree digest rendering below - it walks every literal
        // of the whole query and is the most expensive part of a rewrite attempt.
        if ((sessionStore == null || sessionStore.isEmpty())
                && !BaselineManager.getInstance().hasBaselines()) {
            return null;
        }
        // Replay disables MV rewrites. Leave explicit MV choices to the original query's planner.
        if (SPMPlanTreeSupport.anySelectHint(userPlan,
                hint -> hint instanceof SelectHintUseMv || SPMOptimizer.isStrictCastHint(hint))
                || SPMPlanTreeSupport.hasNonUniformSetVarHints(userPlan)) {
            return null;
        }
        // SELECT... INTO OUTFILE writes to a destination that lives OUTSIDE the plan
        // expressions: the generic match cannot see a different path / format and the
        // rewritten tree keeps the CAPTURED sink fields, so a replay would export to the
        // baseline's destination. SPM refuses to rewrite such statements (the original
        // query runs normally, which is always correct).
        if (SPMPlanTreeSupport.containsFileSink(userPlan)) {
            LOG.info("SPM tryRewritePlan: the statement writes to a file sink (OUTFILE); keeping"
                    + " the original plan");
            return null;
        }
        // Query identity excludes SELECT hints. Both replay paths restore only the caller's SET_VAR
        // assignments. The frozen contract separately checks result-sensitive session settings.
        // Level 1/2 use the FULL-QUERY value-free digest (Plan.toSpmDigest renders every
        // literal as "?", so the digest is value-independent). The digest is computed on a
        // namespace-qualified COPY: "FROM t" is keyed as the CURRENT catalog/db's t, so a
        // baseline captured under db1 can never match the same text executed under db2
        // (the frozen planSql is fully qualified and would silently keep running against
        // db1.t). Explicitly qualified references stay verbatim on both sides, and so do
        // references to a CTE alias: those bind inside the query's own WITH clause and are
        // therefore namespace-independent.
        LogicalPlan matchPlan = SPMPlanTreeSupport.namespaceQualified(userPlan,
                captureCatalogName(ctx), captureDatabaseName(ctx));
        String queryDigest = matchPlan.toSpmDigest();
        long queryHash = SPMUtils.hashOf(queryDigest);
        // SESSION-scope baselines of the current connection are consulted BEFORE the
        // global ones, so a session baseline can override a global baseline for this
        // session only; each candidate list is already priority-ordered.
        List<BaselinePlan> sessionCandidates = sessionStore == null ? List.of()
                : sessionStore.findCandidateBaselines(queryDigest, queryHash);
        // Iterables.concat opens the second iterator only after exhausting the first.
        // A usable SESSION baseline never waits for a GLOBAL cold-bucket read.
        Iterable<BaselinePlan> candidates = Iterables.concat(sessionCandidates, () -> {
            if (System.currentTimeMillis() >= deadline) {
                return java.util.Collections.emptyIterator();
            }
            return BaselineManager.getInstance().findCandidateBaselines(queryDigest, queryHash, deadline).iterator();
        });
        // View guard (computed lazily on the first structural match, so the per-query
        // hot path pays nothing): the replay of a matched baseline is planned before the
        // normal authorization pass and resolves a view to its base tables, so
        // authorization would check the base tables instead of the view - a view-only
        // user is denied on the base tables, while a base-table user passes the same
        // view query without any view check. View queries keep the original plan.
        boolean viewChecked = false;
        boolean viewReferenced = false;
        // Schema-identity guard state (computed lazily, once per query, only after the
        // first structural match): see the check inside the loop.
        boolean schemaChecked = false;
        String currentSchemaFingerprint = null;
        SPMOptimizer.BindAnalysis callerAnalysis = null;
        SPMPlanTreeSupport.ReplayContracts userContracts = new SPMPlanTreeSupport.ReplayContracts(matchPlan);
        for (BaselinePlan candidate : candidates) {
            if (System.currentTimeMillis() > deadline) {
                LOG.info("SPM tryRewritePlan: timeout before matching baseline {}, "
                        + "degrade to the original plan", candidate.getId());
                return null;
            }
            // A permissive capture can freeze an implicit ANY_VALUE. Strict callers must
            // analyse their own grouping expressions before that permissive result can be used.
            if ((candidate.getCreatorSqlMode() & SqlModeHelper.MODE_ONLY_FULL_GROUP_BY) == 0
                    && (ctx.getSessionVariable().getSqlMode() & SqlModeHelper.MODE_ONLY_FULL_GROUP_BY) != 0) {
                continue;
            }
            LogicalPlan bindTree = candidate.getParameterizedBindPlan();
            if (bindTree == null || SPMPlanTreeSupport.hasNonUniformSetVarHints(bindTree)) {
                continue;
            }
            // Level 3: whole-tree structural match + value extraction
            Map<Long, Expression> placeholderValues = new HashMap<>();
            if (!SPMPlanTreeSupport.check(bindTree, matchPlan, placeholderValues)) {
                LOG.debug("SPM candidate {} rejected: STRUCTURE_OR_ROLE", candidate.getId());
                continue;
            }
            LOG.info("SPM tryRewritePlan: baseline {} matched, extracted {} placeholder values",
                    candidate.getId(), placeholderValues.size());
            if (!viewChecked) {
                viewChecked = true;
                viewReferenced = SPMPlanTreeSupport.referencesView(ctx, userPlan);
            }
            if (viewReferenced) {
                LOG.info("SPM tryRewritePlan: the query references a view; keeping the original"
                        + " plan so view authorization is preserved");
                return null;
            }
            // Schema-identity guard (see BaselinePlan.schemaFingerprint): the bind key is
            // built from the STILL-UNBOUND query, so SELECT * FROM t WHERE k = 1 keeps
            // the same digest and Level-3 tree after ALTER TABLE t ADD COLUMN extra
            // (or a DROP + CREATE of t), while the frozen plan still emits the
            // creator-time output columns - the matched replay would silently return the
            // old column set. A baseline whose referenced-table fingerprint no longer
            // matches fails closed (the user query keeps its own plan); pre-column rows
            // without a fingerprint skip the check. The current fingerprint is computed
            // once per query, and only after a structural match (hot path pays nothing).
            // The stored fingerprint is the BIND-SIDE tables UNION the PLAN-side tables
            // of the frozen plan; here - BEFORE the query is planned - only the bind side
            // can be recomputed, so the guard checks that every current bind-side entry is
            // still present (a DROP + CREATE / ALTER REPLACES its entry, so drift is still
            // caught). The full comparison, plan side included, runs after planning
            // (see verifyReplayMetadata).
            String bindFingerprint = candidate.getSchemaFingerprint();
            if (bindFingerprint != null && !bindFingerprint.isEmpty()) {
                if (!schemaChecked) {
                    schemaChecked = true;
                    currentSchemaFingerprint =
                            SPMPlanTreeSupport.schemaFingerprint(ctx, userPlan);
                }
                if (!SPMPlanTreeSupport.schemaFingerprintBindSideContained(
                        bindFingerprint, currentSchemaFingerprint)) {
                    LOG.info("SPM tryRewritePlan: baseline {} skipped: the referenced table"
                            + " schema changed since the baseline was created", candidate.getId());
                    continue;
                }
            }
            // The expensive part (value-free digest, candidate lookup, whole-tree check) is
            // already done and a baseline has matched: finish the (cheap) value substitution
            // even when the budget has been consumed. Previously this path re-checked the
            // deadline here and returned null on expiry, silently throwing the completed
            // match away (rewrite degraded to the original plan).
            String frozenBody = validatedFrozenBody(candidate, ctx);
            LogicalPlan rewritten = frozenBody == null ? null
                    : rewriteFromFrozenTree(candidate.getId(), frozenBody, placeholderValues);
            if (rewritten == null) {
                continue;
            }
            // non-expression literals (LIMIT / OFFSET) are long fields, not
            // placeholders; adopt the user's values so a structurally identical query
            // with a different limit is rewritten with the USER limit
            // the frozen sink pinned the CAPTURED output labels: expose the caller's
            // own ones (a value variant must not report the captured header). A shape
            // whose labels CANNOT be aligned skips this baseline instead of exposing
            // the captured header (see UnalignableOutputLabelsException).
            LogicalPlan alignedReplay;
            try {
                alignedReplay = SPMPlanTreeSupport.alignRootOutputLabels(rewritten,
                        matchPlan);
            } catch (SPMPlanTreeSupport.UnalignableOutputLabelsException unalignable) {
                LOG.info("SPM tryRewritePlan: baseline {} skipped: {}",
                        candidate.getId(), unalignable.getMessage());
                continue;
            }
            LogicalPlan replay = SPMPlanTreeSupport.mergeLimits(alignedReplay, matchPlan);
            SPMPlanTreeSupport.ReplayContracts replayContracts = new SPMPlanTreeSupport.ReplayContracts(replay);
            // Reordering a self-join can renumber repeated scans. The digest masks literal
            // values, so compare every limit and offset as well, ignoring only scan ordinals.
            // A changed page or an extra branch limit must pass the stricter check below.
            boolean sameFrozenStatement = candidate.getPlanSqlDigest() != null
                    && candidate.getPlanSqlDigest().equals(queryDigest)
                    && SPMPlanTreeSupport.rowLimitsEquivalentModuloOccurrence(replayContracts, userContracts);
            if (!SPMPlanTreeSupport.orderContractPreserved(replayContracts, userContracts)
                    || (!sameFrozenStatement
                            && !limitContractPreserved(replayContracts, userContracts, bindTree))) {
                LOG.info("SPM tryRewritePlan: baseline {} skipped: its plan cannot carry"
                                + " the caller's LIMIT / OFFSET / ORDER BY contract"
                                + " (caller {}, replayed {}, replayedCapsWithinCaller={},"
                                + " callerCapsSurvive={}, callerOrder={}, replayOrder={})",
                        candidate.getId(),
                        Arrays.toString(SPMPlanTreeSupport.topLevelLimitOf(matchPlan)),
                        Arrays.toString(SPMPlanTreeSupport.topLevelLimitOf(replay)),
                        SPMPlanTreeSupport.rowLimitsWithin(replayContracts, userContracts),
                        SPMPlanTreeSupport.rowLimitsSurviveReplay(replayContracts, userContracts),
                        userContracts.order(),
                        replayContracts.order());
                continue;
            }
            LogicalPlan withCallerHints = SPMPlanTreeSupport.attachCallerSetVarHints(replay, matchPlan);
            if (withCallerHints == null) {
                LOG.info("SPM tryRewritePlan: baseline {} skipped: SET_VAR assignments cannot be unified",
                        candidate.getId());
                continue;
            }
            if (!SPMContextFunctions.replayResolvesToBuiltins(withCallerHints, ctx)) {
                LOG.info("SPM tryRewritePlan: baseline {} skipped: context function resolution changed",
                        candidate.getId());
                continue;
            }
            try {
                if (callerAnalysis == null) {
                    String callerSql = ctx.getStatementContext().getOriginStatement() == null
                            ? candidate.getBindSql() : ctx.getStatementContext().getOriginStatement().originStmt;
                    callerAnalysis = SPMOptimizer.validateBindAnalysis(ctx, userPlan, callerSql,
                            VariableMgr.cloneSessionVariable(ctx.getSessionVariable()));
                }
                SPMOptimizer.BindAnalysis replayAnalysis = SPMOptimizer.validateBindAnalysis(ctx, withCallerHints,
                        candidate.getPlanSql(), VariableMgr.cloneSessionVariable(ctx.getSessionVariable()));
                if (!callerAnalysis.outputTypes().equals(replayAnalysis.outputTypes())) {
                    LOG.info("SPM baseline {} skipped: caller types {} differ from replay types {}",
                            candidate.getId(), callerAnalysis.outputTypes(), replayAnalysis.outputTypes());
                    continue;
                }
                if (!SPMAliasCalls.matches(frozenBody,
                        callerAnalysis.aliasContract(), replayAnalysis.aliasContract())) {
                    LOG.info("SPM baseline {} skipped: ALIAS binding contract changed", candidate.getId());
                    continue;
                }
            } catch (RuntimeException e) {
                LOG.info("SPM baseline {} skipped: normal analysis failed: {}", candidate.getId(), e.getMessage());
                continue;
            }
            LOG.info("SPM replay baseline {} from frozen planSql (id substitution)", candidate.getId());
            usedBaselineId = candidate.getId();
            usedBaseline = candidate;
            return withCallerHints;
        }
        return null;
    }

    /** Persist the V1 version and source-role identity with the frozen SQL, not executable casts. */
    static String frozenContractPrefix(BaselinePlan baseline, SessionVariable session) {
        return FREEZE_V1_PREFIX + "/* roles:" + baseline.getMarkerRoleDigest()
                + " semantics:" + semanticContract(session) + " */ ";
    }

    /** Reuse Doris's result-affecting variable registry, except settings rebound on replay. */
    private static String semanticContract(SessionVariable session) {
        Map<String, String> settings = new java.util.TreeMap<>(session.getAffectQueryResultInPlanVariables());
        settings.put("short_circuit_evaluation", String.valueOf(session.shortCircuitEvaluation));
        settings.put("prefer_udf_over_builtin", String.valueOf(session.preferUdfOverBuiltin));
        settings.put("enable_new_type_coercion_behavior", String.valueOf(GlobalVariable.enableNewTypeCoercionBehavior));
        // Capture can already have lowered an Apply to a join or LOG to LN. Replay must not
        // bypass a rule disabled by the caller. No rule differences are exempt. Use stable
        // names, omit empty sets, and ignore spelling, ordering and duplicate entries.
        Set<String> disabledRules = session.getDisableNereidsRuleNames();
        if (!disabledRules.isEmpty()) {
            settings.put(SessionVariable.DISABLE_NEREIDS_RULES, new TreeSet<>(disabledRules).toString());
        }
        BitSet disabledExpressions = session.getDisableNereidsExpressionRules();
        if (!disabledExpressions.isEmpty()) {
            Set<String> names = new TreeSet<>();
            for (ExpressionRuleType rule : ExpressionRuleType.values()) {
                if (disabledExpressions.get(rule.type())) {
                    names.add(rule.name());
                }
            }
            settings.put(SessionVariable.DISABLE_NEREIDS_EXPRESSION_RULES, names.toString());
        }
        // These registry entries are recomputed on replay, whether set by SESSION or SET_VAR.
        settings.keySet().removeAll(Set.of(SessionVariable.ENABLE_DECIMAL256, SessionVariable.DECIMAL_OVERFLOW_SCALE,
                SessionVariable.BLOCK_ENCRYPTION_MODE, SessionVariable.MEMO_LOGICAL_ROW_COUNT_AGGREGATION_POLICY,
                SessionVariable.ARROW_FLIGHT_SQL_MAP_AS_LIST, SessionVariable.SERDE_DIALECT));
        return Long.toUnsignedString(SPMUtils.hashOf(settings.toString()), 16);
    }

    /** Candidate planning failures are misses; cancellation, timeout and JVM errors are not retried. */
    public static boolean canFallbackFromCandidatePlan(ConnectContext ctx, Throwable failure) {
        if (!(failure instanceof Exception) || ctx.isKilled() || Thread.currentThread().isInterrupted()) {
            return false;
        }
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof QueryTimeoutException || cause instanceof InterruptedException
                    || cause instanceof java.util.concurrent.CancellationException || cause instanceof Error) {
                return false;
            }
            if (cause == cause.getCause()) {
                break;
            }
        }
        return true;
    }

    /** Check the caller's pagination after mergeLimits, including limits on individual inputs. */
    private static boolean limitContractPreserved(SPMPlanTreeSupport.ReplayContracts replayed,
            SPMPlanTreeSupport.ReplayContracts userPlan, LogicalPlan bindTree) {
        long[] userLimit = userPlan.topLimit();
        if (userLimit == null) {
            // A nested limit can become the root after a pass-through projection is removed.
            return SPMPlanTreeSupport.rowLimitsWithin(replayed, userPlan);
        }
        if (!Arrays.equals(userLimit, replayed.topLimit())) {
            return false;
        }
        if (replayed.caps().equals(userPlan.caps())) {
            return true;
        }
        // Join reordering can renumber repeated scans. Allow that difference for the outer
        // limit only. When changing pages, keep the exact input check for all nested limits.
        return (SPMPlanTreeSupport.onlyTopCap(replayed)
                || Arrays.equals(userLimit, SPMPlanTreeSupport.topLevelLimitOf(bindTree)))
                && SPMPlanTreeSupport.topCapContractPreserved(replayed, userPlan);
    }

    private static String validatedFrozenBody(BaselinePlan candidate, ConnectContext ctx) {
        if (ctx == null) {
            return null;
        }
        String planSql = candidate.getPlanSql();
        String prefix = frozenContractPrefix(candidate, ctx.getSessionVariable());
        if (planSql == null || !planSql.startsWith(prefix)) {
            LOG.debug("SPM candidate {} rejected: FROZEN_CONTRACT", candidate.getId());
            return null;
        }
        return planSql.substring(prefix.length());
    }

    /** Parses certified frozen SQL under the default SQL mode and substitutes values by marker id. */
    private static LogicalPlan rewriteFromFrozenTree(long baselineId, String frozenBody,
            Map<Long, Expression> placeholderValues) {
        try {
            // The frozen text is SPM's own rendering, produced for the DEFAULT sql_mode
            // (backslash escapes active - see SPMPlan2SQLBuilder.quoteSqlString). Pin that
            // mode for this re-parse: inheriting a NO_BACKSLASH_ESCAPES session would
            // decode the doubled backslashes to a different value and could select
            // another external ref.
            Plan parsed = SPMPlanTreeSupport.parseFrozenSqlWithoutSetVarSideEffects(frozenBody);
            if (!(parsed instanceof LogicalPlan) || parsed instanceof Command) {
                return null;
            }
            Set<Long> required = new HashSet<>(placeholderValues.keySet());
            SPMFrozenTreeReplacer replacer = new SPMFrozenTreeReplacer(required);
            LogicalPlan rewritten = SPMPlanTreeSupport.transform(
                    (LogicalPlan) parsed, expr -> expr.accept(replacer, placeholderValues));
            // safety net: a plan-only placeholder (no user value extracted) would reach
            // the analyzer as an unregistered function - never rewrite with it
            if (!required.isEmpty() || SPMPlanTreeSupport.containsFrozenPlaceholder(rewritten)) {
                LOG.info("SPM replay baseline {} marker replacement rejected: remaining={}, missing={}, rejected={}",
                        baselineId, required, replacer.missingIds(), replacer.rejectedIds());
                return null;
            }
            // Generated frozen SQL omits SET_VAR. The caller's hints are attached after alignment.
            return rewritten;
        } catch (Throwable t) {
            LOG.info("SPM replay baseline {} frozen replay unavailable: the frozen text does"
                            + " not re-parse ({}: {})", baselineId,
                    t.getClass().getSimpleName(), t.getMessage());
            return null;
        }
    }

    /**
     * The effective catalog name of the creation / matching context (null when unknown);
     * part of the namespace-qualified matching key.
     */
    private static String captureCatalogName(ConnectContext ctx) {
        return ctx == null || ctx.getCurrentCatalog() == null
                ? null : ctx.getCurrentCatalog().getName();
    }

    /** The effective database of the creation / matching context (null when unknown). */
    private static String captureDatabaseName(ConnectContext ctx) {
        return ctx == null ? null : ctx.getDatabase();
    }

    /**
     * Post-planning metadata revalidation of a replayed baseline (the replay-side half
     * of the frozen-metadata binding, see
     * SPMPlanTreeSupport.schemaFingerprintForCreate): the pre-match fingerprint guard
     * runs BEFORE the query planner takes its metadata locks, so an ALTER TABLE
     * committing in between would let the frozen SQL be planned against a DIFFERENT
     * schema than the one it was validated against (and than the one its output slots
     * were frozen with). This re-checks the stored fingerprint against the metadata
     * the REPLAYED plan was actually planned with - the planned PhysicalPlan's catalog
     * relations plus the baseline's own bind tree resolved in this context. A mismatch
     * surfaces as a rewrite failure; the caller's enable_spm_fallback policy decides
     * whether to re-plan the original query (enabled) or surface the error (disabled).
     *
     * Parameter statementContext: the context that matched and planned the replay
     * Parameter plannedPlan: the replayed plan after planning
     */
    public static void verifyReplayMetadata(StatementContext statementContext, Plan plannedPlan) {
        long baselineId = statementContext.getSpmUsedBaselineId();
        if (plannedPlan == null || baselineId < 0) {
            return;
        }
        ConnectContext ctx = statementContext.getConnectContext();
        // Prefer the baseline OBJECT retained on the statement context: re-fetching by id
        // can silently miss it after a concurrent DROP / refresh, and returning then
        // would skip the post-plan schema check exactly when a table DDL may have
        // committed between the pre-match validation and the replay planning.
        // A forwarded executor can have a different StatementContext from the connection.
        BaselinePlan baseline = statementContext.getSpmUsedBaseline();
        if (baseline != null && baseline.getId() != baselineId) {
            throw new IllegalStateException("SPM replay baseline id does not match its retained baseline");
        }
        if (baseline == null) {
            baseline = ctx.getSessionBaselineStore() == null
                    ? null : ctx.getSessionBaselineStore().getBaseline(baselineId);
        }
        if (baseline == null) {
            baseline = BaselineManager.getInstance().getBaseline(baselineId);
        }
        if (baseline == null) {
            // A recorded id whose baseline is gone (concurrent DROP / refresh): the stored
            // fingerprint can no longer be revalidated and the frozen SQL may be a stale
            // SELECT * output list - fail so the caller applies its fallback policy
            // instead of silently keeping the replay.
            throw new org.apache.doris.nereids.exceptions.AnalysisException(
                    "SPM baseline " + baselineId + " disappeared before the replay"
                            + " validation; keeping the original query");
        }
        String stored = baseline.getSchemaFingerprint();
        if (stored == null || stored.isEmpty()) {
            return;
        }
        String current = SPMPlanTreeSupport.schemaFingerprintForReplay(
                ctx, statementContext, baseline.getParameterizedBindPlan(), plannedPlan, baseline.getPlanSql());
        // tolerance: a row persisted before the nullability section existed carries
        // section-less entries (see SPMPlanTreeSupport.legacyEntryOf); a row written
        // since must match exactly, so a nullability change between the pre-match
        // validation and this post-plan check still fails closed
        if (!SPMPlanTreeSupport.schemaFingerprintEquivalent(stored, current)) {
            LOG.warn("SPM replay metadata mismatch for baseline {}: stored=[{}] current=[{}]",
                    baselineId, stored, current);
            throw new org.apache.doris.nereids.exceptions.AnalysisException(
                    "SPM replay metadata changed between validation and planning; keeping"
                            + " the original query for baseline " + baselineId);
        }
    }

    // baseline creation.

    /**
     * Rejects replay-time values whose bindings cannot be deferred, notably session
     * and user variables. Direct builtin clocks and context functions may be retained
     * in the frozen SQL, provided binding and round-trip verification prove their
     * identity, precision and occurrences. Their evaluated values are never stored
     * as part of the frozen text; normal replay evaluates them in the caller's session.
     * The transitive alias-body variable guard remains necessary: aliases expand
     * during analysis. Supported dynamic leaves are recorded and preserved when the
     * actual alias builder expands them.
     * This guard runs on both the bind and plan inputs before parameterization.
     * If a direct call cannot be certified for freezing, the original text remains
     * available to the ordinary parameterized replay path.
     */
    private static void rejectCreatorContextExpressions(LogicalPlan bindPlan, LogicalPlan planPlan,
            String bindSql) throws AnalysisException {
        if (SPMPlanTreeSupport.containsUnsupportedCreatorContextExpression(bindPlan)
                || SPMPlanTreeSupport.containsUnsupportedCreatorContextExpression(planPlan)) {
            throw new AnalysisException("SPM does not support replay-time context expressions"
                    + " that cannot be preserved, including user/session variables: " + bindSql);
        }
        // Alias bodies are not visible in the submitted tree. Reject variables before
        // parameterization; supported context calls are tracked at actual expansion.
        ConnectContext currentCtx = ConnectContext.get();
        if (SPMPlanTreeSupport.containsUnsupportedContextInAliasBodies(currentCtx, bindPlan)
                || SPMPlanTreeSupport.containsUnsupportedContextInAliasBodies(currentCtx, planPlan)) {
            throw new AnalysisException("SPM does not support replay-time context expressions"
                    + " that cannot be preserved inside a resolved ALIAS FUNCTION body, including"
                    + " user/session variables: " + bindSql);
        }
    }

    /**
     * Builds a GLOBAL baseline candidate from bind and plan SQL. Parses both texts in the creator mode, validates
     * supported correspondence, parameterizes supported literals and optimizes the plan. Returns a candidate only
     * after decompilation and replay validation succeed.
     */
    public BaselinePlan buildBaselineFromSql(ConnectContext ctx, String bindSql, String planSql)
            throws UserException {
        // The 3-arg entry is the GLOBAL create / capture path; temporary tables are
        // rejected there (the frozen planSql would carry the creator session's internal
        // temp name). The CREATE command uses the 4-arg overload to allow a SESSION-scope
        // baseline over the session's own temporary table.
        return buildBaselineFromSql(ctx, bindSql, planSql, true);
    }

    /**
     * Builds a baseline from SQL texts with a SPM-mode optimized planSql, with an explicit
     * storage scope for the mutable-constraint / temporary-table guards.
     *
     * Parameter ctx: the connect context (catalog + session variables)
     * Parameter bindSql: the binding SQL (SELECT)
     * Parameter planSql: the plan SQL (SELECT, may contain SET_VAR hints)
     * Parameter globalScope: whether the baseline is stored in the shared GLOBAL store
     * Returns: the constructed BaselinePlan (not yet stored)
     * Throws UserException: when the SQLs cannot be parsed / planned
     */
    public BaselinePlan buildBaselineFromSql(ConnectContext ctx, String bindSql, String planSql,
            boolean globalScope) throws UserException {
        // Save the mode before either input is parsed. Parsing applies SET_VAR to the live session,
        // and planning applies it again, but neither assignment may decide the persisted parser mode.
        // A later reload must build bind expressions such as a || b exactly as CREATE did.
        final long creatorMode = SqlModeHelper.currentMode();
        // Pin both inputs to that mode. The bind hint can change the real session between these calls;
        // without the override, identical a || b expressions could become OR in bind and CONCAT in plan.
        // This controls parser reads only; SET_VAR assignments remain active until statement cleanup.
        LogicalPlan bindPlan = parseSelectWithSqlMode(creatorMode, bindSql,
                "SPM bindSql must be a SELECT statement: " + bindSql);
        rejectMaterializedViewHints(bindPlan);
        boolean sameSql = bindSql.equals(planSql);
        // BIND owns the creation environment. Read WITH without running its setters, even on rejection.
        SessionVariable bindSession = VariableMgr.cloneSessionVariable(ctx.getSessionVariable());
        LogicalPlan planPlan = sameSql ? bindPlan : parseManualPlan(creatorMode, planSql, bindPlan);
        // The destination of SELECT... INTO OUTFILE lives outside the plan expressions:
        // the match cannot compare it and the rewritten tree keeps the captured sink, so
        // replay would export to the baseline's destination. Reject instead of freezing.
        if (SPMPlanTreeSupport.containsFileSink(bindPlan)
                || SPMPlanTreeSupport.containsFileSink(planPlan)) {
            throw new AnalysisException(
                    "SPM does not support SELECT ... INTO OUTFILE statements: " + bindSql);
        }
        rejectCreatorContextExpressions(bindPlan, planPlan, bindSql);
        // Compare table names in the creation namespace. Keep the parsed inputs for ordinary
        // planning and parameterization so a reload from the submitted text builds the same trees.
        String catalog = captureCatalogName(ctx);
        String database = captureDatabaseName(ctx);
        LogicalPlan qualifiedBind = SPMPlanTreeSupport.namespaceQualified(bindPlan, catalog, database);
        LogicalPlan qualifiedPlan = sameSql ? qualifiedBind
                : SPMPlanTreeSupport.namespaceQualified(planPlan, catalog, database);
        SPMPlanTreeSupport.rejectManualPlanMismatch(qualifiedBind, qualifiedPlan, bindSql);
        String bindDigest = qualifiedBind.toSpmDigest();
        // Forwarded CREATE identifies the submitted WITH text, even when we store decompiled SQL.
        String planDigest = sameSql ? bindDigest : qualifiedPlan.toSpmDigest();
        // key(...) folds a named secret into a constant during optimization, and the parsed
        // form of KEY db.key is an EncryptKeyRef (NOT an UnboundFunction): reject on BOTH
        // parsed inputs BEFORE optimizing / storing anything.
        if (bindPlan != planPlan
                && !SPMContextFunctions.structure(bindPlan).equals(SPMContextFunctions.structure(planPlan))) {
            throw new AnalysisException("SPM cannot align the plan SQL with the bind SQL: "
                    + "context function calls or precision arguments differ");
        }
        SPMPlanTreeSupport.rejectVolatileFunctionDependencies(bindPlan, planPlan);
        // Collect the bind types and ALIAS bindings in the same pass that checks ordinary
        // Rewrite (e.g. strict invalid casts). Keep the bind snapshot pristine for replay.
        SPMOptimizer.BindAnalysis bindAnalysis = SPMOptimizer.validateReplayPlan(ctx, bindPlan, bindSql,
                VariableMgr.cloneSessionVariable(bindSession), null);
        if (!sameSql) {
            SPMOptimizer.validatePlan(ctx, planPlan, planSql, VariableMgr.cloneSessionVariable(bindSession));
        }
        validateFreezeEligibility(ctx, bindPlan, planPlan);
        // Parameterize both whole trees with ONE shared builder (placeholder ids aligned
        // across bind / plan), then optimize the PARAMETERIZED plan tree so the frozen
        // planSql keeps the placeholder ids for the rewrite-time value substitution.
        SPMPlaceholderBuilder parameterizeBuilder = new SPMPlaceholderBuilder();
        Pair<LogicalPlan, LogicalPlan> trees = parameterizeWholeTrees(bindPlan, planPlan,
                parameterizeBuilder);
        LogicalPlan parameterizedPlan = trees.second;
        SPMOptimizer.OptimizeResult optimizeResult;
        String frozenSql;
        try {
            // Strip the creator's policy only for capture. Ordinary replay applies the caller's policy.
            optimizeResult = SPMOptimizer.optimize(ctx, SPMPlanTreeSupport.stripCheckPolicy(parameterizedPlan),
                    planSql);
            if (!optimizeResult.getAliasContract().equals(bindAnalysis.aliasContract())) {
                throw new AnalysisException("ALIAS bindings differ between bind and capture");
            }
            // Reject the creator's session-local table before rendering its internal name.
            if (globalScope) {
                rejectTemporaryRelations(optimizeResult, bindSql);
            }
            frozenSql = decompileFrozenPlan(ctx, parameterizedPlan, optimizeResult, globalScope);
            validateFrozenTextReplannable(ctx, bindSession, frozenSql, qualifiedBind,
                    bindDigest.equals(planDigest), trees.first, parameterizedPlan,
                    parameterizeBuilder.getGroupingColumnTargets(), bindAnalysis);
        } catch (UserException | RuntimeException e) {
            String detail = e instanceof UserException ? ((UserException) e).getDetailMessage() : e.getMessage();
            throw new AnalysisException("SPM cannot freeze baseline: " + detail, e);
        }
        BaselinePlan baseline = assembleBaseline(bindPlan, trees.first, parameterizedPlan, bindSql,
                frozenSql, optimizeResult.getCost(), bindDigest, planDigest, creatorMode);
        baseline.setPlanSql(frozenContractPrefix(baseline, bindSession) + frozenSql);
        // Schema identity of the referenced tables, validated again before every replay
        // (see SPMPlanTreeSupport.schemaFingerprintForCreate): the PLAN side comes from
        // the OPTIMIZED plan's own relations - the under-lock metadata snapshot the
        // frozen output slots were built from - and the BIND side keeps the bind-tree
        // resolution; the union also covers tables only the stored plan uses. The
        // function names come from the STORED TEXT (frozenSql), so a re-plan that picks
        // an equivalent builtin with another name (years_add vs date_add) cannot break
        // the symmetric revalidation.
        baseline.setSchemaFingerprint(
                SPMPlanTreeSupport.schemaFingerprintForCreateFromLockedEntries(
                        ctx, bindPlan, frozenSql, optimizeResult.getTableFingerprints(),
                        optimizeResult.getBindFunctionDependencies(),
                        optimizeResult.getFunctionRegistryVersion()));
        return baseline;
    }

    /** Reject temporary relations in the optimized GLOBAL plan. */
    private static void rejectTemporaryRelations(SPMOptimizer.OptimizeResult optimizeResult,
            String bindSql) throws AnalysisException {
        final boolean[] found = {false};
        SPMPlanTreeSupport.<RuntimeException>walkPlans(optimizeResult.getPhysicalPlan(), node -> {
            if (!found[0] && node instanceof PhysicalCatalogRelation
                    && ((PhysicalCatalogRelation) node).getTable().isTemporary()) {
                found[0] = true;
            }
        });
        if (found[0]) {
            throw new AnalysisException("SPM does not support GLOBAL baselines over temporary tables: "
                    + bindSql);
        }
    }

    /** Replay the candidate with the creation values before publishing it in either scope. */
    private static void validateFrozenTextReplannable(ConnectContext ctx, SessionVariable bindSession,
            String frozenSql, LogicalPlan qualifiedBind, boolean sameDigest,
            LogicalPlan parameterizedBind, Plan parameterizedPlan,
            Set<Set<Long>> groupingColumnTargets, SPMOptimizer.BindAnalysis bindAnalysis) throws AnalysisException {
        LogicalPlan parsed = SPMPlanTreeSupport.parseFrozenSqlWithoutSetVarSideEffects(frozenSql);
        if (!groupingColumnTargets.isEmpty()
                && !SPMGroupByOrdinalValidator.preservesTargets(parsed, parameterizedPlan, groupingColumnTargets)) {
            throw new AnalysisException("cannot preserve grouping-column targets");
        }
        // Use the creation values for the first replay, including the options of list markers.
        Map<Long, Expression> placeholderValues = collectPlaceholderValues(parameterizedPlan);
        Set<Long> requiredMarkers = new HashSet<>(SPMPlanTreeSupport.collectPlaceholderIds(parameterizedPlan));
        SPMFrozenTreeReplacer replacer = new SPMFrozenTreeReplacer(requiredMarkers);
        LogicalPlan substituted = SPMPlanTreeSupport.transform(parsed,
                expr -> expr.accept(replacer, placeholderValues));
        if (!requiredMarkers.isEmpty() || SPMPlanTreeSupport.containsFrozenPlaceholder(substituted)) {
            throw new AnalysisException("placeholder substitution failed, remaining=" + requiredMarkers
                    + ", missing=" + replacer.missingIds() + ", rejected=" + replacer.rejectedIds());
        }
        // A re-plannable tree can still be unusable for replay, for example a
        // derived table folded to a one-row relation whose outputs cannot be aligned.
        LogicalPlan aligned = SPMPlanTreeSupport.alignRootOutputLabels(substituted, qualifiedBind);
        LogicalPlan replay = SPMPlanTreeSupport.mergeLimits(aligned, qualifiedBind);
        SPMPlanTreeSupport.ReplayContracts caller = new SPMPlanTreeSupport.ReplayContracts(qualifiedBind);
        SPMPlanTreeSupport.ReplayContracts replayed = new SPMPlanTreeSupport.ReplayContracts(replay);
        boolean sameStatement = sameDigest
                && SPMPlanTreeSupport.rowLimitsEquivalentModuloOccurrence(replayed, caller);
        if (!SPMPlanTreeSupport.orderContractPreserved(replayed, caller)
                || (!sameStatement && !limitContractPreserved(replayed, caller, parameterizedBind))) {
            throw new AnalysisException("cannot preserve LIMIT / OFFSET / ORDER BY");
        }
        LogicalPlan withCallerHints = SPMPlanTreeSupport.attachCallerSetVarHints(replay, qualifiedBind);
        if (withCallerHints == null) {
            throw new AnalysisException("cannot restore SET_VAR hints");
        }
        if (!SPMContextFunctions.replayResolvesToBuiltins(withCallerHints, ctx)) {
            throw new AnalysisException("context function resolution changed");
        }
        SPMOptimizer.validateReplayPlan(ctx, withCallerHints, frozenSql,
                VariableMgr.cloneSessionVariable(bindSession), bindAnalysis);
    }

    /**
     * Collects scalar payload expressions and list marker nodes by id from the writer plan for the CREATE-time
     * replay probe.
     */
    private static Map<Long, Expression> collectPlaceholderValues(Plan plan) {
        Map<Long, Expression> values = new HashMap<>();
        collectPlaceholderValues(plan, values);
        return values;
    }

    private static void collectPlaceholderValues(Plan plan, Map<Long, Expression> values) {
        SPMPlanTreeSupport.<RuntimeException>walkPlans(plan, (Plan node) -> {
            for (Expression expr : node.getExpressions()) {
                collectPlaceholderValues(expr, values);
            }
            if (node instanceof PhysicalUnion) {
                for (List<NamedExpression> row : ((PhysicalUnion) node).getConstantExprsList()) {
                    for (Expression cell : row) {
                        collectPlaceholderValues(cell, values);
                    }
                }
            }
        });
    }

    private static void collectPlaceholderValues(Expression expr, Map<Long, Expression> values) {
        if (expr instanceof SpmConstVar) {
            values.putIfAbsent(((SpmConstVar) expr).getId(), ((SpmConstVar) expr).getValue());
        }
        if (expr instanceof SpmConstList) {
            // The IN-list placeholder KEEPS its original values as children, so the
            // create-time replan probe can substitute it as well: the validation of a
            // list-containing frozen text used to be skipped entirely (accepted
            // unvalidated), which is how texts that only fail on re-analysis were
            // stored.
            values.putIfAbsent(((SpmConstList) expr).getId(), expr);
        }
        if (expr instanceof SubqueryExpr) {
            Plan subqueryPlan = ((SubqueryExpr) expr).getQueryPlan();
            collectPlaceholderValues(subqueryPlan, values);
        }
        if (expr instanceof UnboundStar) {
            for (Expression replacement : ((UnboundStar) expr).getReplacedAlias()) {
                collectPlaceholderValues(replacement, values);
            }
        }
        for (Expression child : expr.children()) {
            collectPlaceholderValues(child, values);
        }
    }

    /**
     * Checks the parsed inputs before optimizing. Once freezing is ruled out, no further
     * freeze eligibility checks are necessary. Check inexpensive structural properties
     * before resolving relations for the view check.
     */
    static void validateFreezeEligibility(ConnectContext ctx, LogicalPlan bindPlan, LogicalPlan planPlan)
            throws AnalysisException {
        if ((ctx != null && ctx.getSessionVariable().enableStrictCast)
                || SPMPlanTreeSupport.anySelectHint(bindPlan, SPMOptimizer::isStrictCastHint)
                || (bindPlan != planPlan
                        && SPMPlanTreeSupport.anySelectHint(planPlan, SPMOptimizer::isStrictCastHint))) {
            throw new AnalysisException("SPM cannot freeze baseline: strict CAST mode or hint");
        }
        if (!SPMFreezeShape.supports(bindPlan) || (bindPlan != planPlan && !SPMFreezeShape.supports(planPlan))) {
            throw new AnalysisException("SPM cannot freeze baseline: unsupported expression shape");
        }
        if (SPMPlanTreeSupport.hasNonUniformSetVarHints(bindPlan)
                || (bindPlan != planPlan && SPMPlanTreeSupport.hasNonUniformSetVarHints(planPlan))) {
            throw new AnalysisException("SPM cannot freeze baseline: SET_VAR assignments cannot be unified");
        }
        if (SPMPlanTreeSupport.requiresSessionSensitiveReplay(bindPlan)
                || (bindPlan != planPlan
                    && SPMPlanTreeSupport.requiresSessionSensitiveReplay(planPlan))) {
            throw new AnalysisException("SPM cannot freeze baseline: session-dependent expression");
        }
        if (SPMPlanTreeSupport.referencesView(ctx, bindPlan)
                || (bindPlan != planPlan && SPMPlanTreeSupport.referencesView(ctx, planPlan))) {
            throw new AnalysisException("SPM cannot freeze baseline: query references a view");
        }
        if (!SPMContextFunctions.resolvesToBuiltins(bindPlan)
                || (bindPlan != planPlan && !SPMContextFunctions.resolvesToBuiltins(planPlan))) {
            throw new AnalysisException("SPM cannot freeze baseline: context function is not a builtin");
        }
    }

    /** Decompiles only when the analyzed plan did not expose a concrete session-sensitive expression. */
    private static String decompileFrozenPlan(ConnectContext ctx, LogicalPlan original,
            SPMOptimizer.OptimizeResult optimizeResult, boolean globalScope) throws AnalysisException {
        if (!optimizeResult.getAliasIds().isEmpty()) {
            String restored = SPMDirectAlias.restore(ctx, original, optimizeResult.getImplicitTargets());
            if (restored != null) {
                return SPMAliasCalls.annotate(restored, optimizeResult.getAliasContract());
            }
        }
        if (optimizeResult.hasConcreteSessionSensitiveExpression()) {
            throw new AnalysisException("capture resolved a session-dependent expression");
        }
        SPMPlan2SQLBuilder renderer = new SPMPlan2SQLBuilder(optimizeResult.getPartitionNames(),
                optimizeResult.getImplicitTargets(), optimizeResult.getIndexPins(),
                globalScope ? null : ctx.getSessionId());
        String sql = renderer.toSQL(optimizeResult.getPhysicalPlan(), original);
        if (!SPMAliasCalls.preservesCalls(sql, optimizeResult.getAliasIds())) {
            throw new AnalysisException("ALIAS invocations did not survive optimization");
        }
        if (!optimizeResult.getContextSignatures().isEmpty()) {
            Plan rendered = SPMPlanTreeSupport.parseFrozenSqlWithoutSetVarSideEffects(sql);
            if (!SPMContextFunctions.preservesCalls(optimizeResult.getContextCounts(), rendered)
                    || !SPMContextFunctions.resolvesToBuiltins(rendered)
                    || !optimizeResult.getContextSignatures().equals(SPMContextFunctions.signatures(rendered))) {
                throw new AnalysisException("context function identities, precision or occurrences changed");
            }
        }
        return SPMAliasCalls.annotate(sql, optimizeResult.getAliasContract());
    }

    /**
     * Parameterizes bind and plan trees with one builder. Each tree resets traversal scopes so corresponding
     * occurrences can reuse ids. Identical plan objects share one result. A separate plan tree whose marker ids
     * are not supplied by the bind tree is rejected during creation.
     */
    private static Pair<LogicalPlan, LogicalPlan> parameterizeWholeTrees(
            LogicalPlan bindPlan, LogicalPlan planPlan, SPMPlaceholderBuilder builder) {
        LogicalPlan parameterizedBind = parameterizeWholeTree(builder, bindPlan);
        if (planPlan == bindPlan) {
            // bindSql == planSql: one parse, one parameterization serves both roles
            return Pair.of(parameterizedBind, parameterizedBind);
        }
        LogicalPlan parameterizedPlan = parameterizeWholeTree(builder, planPlan);
        // Every plan-side placeholder must be SUPPLIED by the bind side: matching
        // extracts values only for the bind tree's ids, and both replay paths reject an
        // id they have no value for - such a baseline could never match (a manual plan
        // whose only difference is a renamed table alias parameterizes its literals
        // under a different parent signature: "FROM t a WHERE a.k = 1" vs "FROM t b
        // WHERE b.k = 1"). Reject the CREATE with a clear error instead of storing a
        // permanently unusable row.
        java.util.Set<Long> bindIds = SPMPlanTreeSupport.collectPlaceholderIds(parameterizedBind);
        java.util.Set<Long> planOnly = SPMPlanTreeSupport.collectPlaceholderIds(parameterizedPlan);
        planOnly.removeAll(bindIds);
        if (!planOnly.isEmpty()) {
            throw new org.apache.doris.nereids.exceptions.AnalysisException(
                    "SPM cannot align the plan SQL with the bind SQL:"
                    + " the plan side introduces placeholder literals (ids " + planOnly
                    + ") the bind side never supplies. Most often the two statements"
                    + " differ in a table alias (t a vs t b) or in an expression the"
                    + " optimizer rewrote; write both statements with the same aliases"
                    + " and literals.");
        }
        return Pair.of(parameterizedBind, parameterizedPlan);
    }

    /** Parameterizes one whole tree with the given (possibly shared) builder. */
    private static LogicalPlan parameterizeWholeTree(SPMPlaceholderBuilder builder,
            LogicalPlan plan) {
        // one tree = one block-numbering run: corresponding blocks of the bind tree and
        // the (separately parsed) plan tree keep corresponding numbers
        builder.startNewTree(plan);
        return SPMPlanTreeSupport.transform(plan, builder);
    }

    /**
     * Assembles a BaselinePlan from the parameterized trees and the persisted scalar
     * fields (bindSql / planSql texts, value-free digest / hash of the bind tree, cost).
     * Shared by every creation entry so the digest / hash / tree wiring stays in one
     * place.
     */
    private static BaselinePlan assembleBaseline(LogicalPlan bindPlan, LogicalPlan parameterizedBind,
            LogicalPlan parameterizedPlan, String bindSql, String planSql, double cost,
            String bindDigest, String planDigest, long creatorSqlMode) {
        // Volatile non-table dependencies (key(...)) are rejected before anything is
        // stored - on both inputs, including a bound EncryptKeyRef; alias-UDF bodies are
        // tracked by the schema fingerprint instead.
        SPMPlanTreeSupport.rejectVolatileFunctionDependencies(bindPlan, parameterizedPlan);
        BaselinePlan baseline = new BaselinePlan();
        baseline.setCreatorSqlMode(creatorSqlMode);
        baseline.setBindSql(bindSql);
        // The qualified digest selects candidates. The parameterized tree checks literal roles
        // and structural details that the digest omits, including nested LIMIT and OFFSET.
        baseline.setBindSqlDigest(bindDigest);
        baseline.setBindSqlHash(SPMUtils.hashOf(bindDigest));
        baseline.setPlanSqlDigest(planDigest);
        baseline.setPlanSql(planSql);
        baseline.setParameterizedBindPlan(parameterizedBind);
        baseline.setCost(cost);
        return baseline;
    }

    /**
     * Computes the namespace-qualified canonical structural digest used for the bind key without optimization or
     * decompilation. Returns an empty string when computation fails, allowing forwarded confirmation to use other
     * available identity fields.
     */
    public static String canonicalBindDigest(ConnectContext ctx, String bindSql) {
        return canonicalSqlDigest(ctx, bindSql, "bind");
    }

    /**
     * Computes the canonical structural digest of submitted plan SQL, independently of its later decompiled
     * rendering. Returns an empty string when computation fails; forwarded confirmation decides whether other
     * available identity fields suffice.
     */
    public static String canonicalPlanDigest(ConnectContext ctx, String planSql) {
        return canonicalSqlDigest(ctx, planSql, "plan");
    }

    /**
     * The CURRENT bind-side schema fingerprint of a forwarded CREATE's bind SQL (see
     * SPMPlanTreeSupport.schemaFingerprint): computed on the forwarding FE at forward
     * time, so the confirmation of the created row can reject a matching-but-STALE one -
     * after a schema change the repeated CREATE retires the old row (identical bind /
     * plan digests) and writes the replacement under the new fingerprint, and the
     * retiring DELETE may still be invisible when the follower reads the snapshot (see
     * BaselineManager.ForwardedDdlExpectation).
     *
     * Parameter ctx: the forwarding statement's context (may be null in tests)
     * Parameter bindSql: the forwarded CREATE's bind SQL
     * Returns: the fingerprint (possibly empty, never null); "" when the text cannot be
     *         parsed here (the confirmation then falls back to the digest identity)
     */
    public static String canonicalSchemaFingerprint(ConnectContext ctx, String bindSql) {
        try {
            final long creatorMode = SqlModeHelper.currentMode();
            LogicalPlan plan = parseSelectWithSqlMode(creatorMode, bindSql,
                    "SPM bindSql must be a SELECT statement: " + bindSql);
            return SPMPlanTreeSupport.schemaFingerprint(ctx, plan);
        } catch (Throwable t) {
            LOG.debug("SPM cannot precompute the schema fingerprint of a forwarded"
                    + " CREATE ({}); the confirmation falls back to the digest identity",
                    t.getMessage());
            return "";
        }
    }

    /**
     * Computes bind digest, submitted plan digest and bind-side schema fingerprint under one originating parse
     * mode. Each failed identity computation returns an empty string. This keeps a SQL-mode hint in one input from
     * changing how the next input is parsed.
     */
    public static String[] canonicalForwardedCreateIdentities(ConnectContext ctx,
            String bindSql, String planSql) {
        return SqlModeHelper.withSqlMode(originSqlMode(ctx), () -> new String[] {
                canonicalBindDigest(ctx, bindSql),
                canonicalPlanDigest(ctx, planSql),
                canonicalSchemaFingerprint(ctx, bindSql)});
    }

    /**
     * The SPM match key of a statement - the (query digest, structural hash) pair
     * tryRewritePlan matches baselines on - or null when the text is not a
     * plan-rewritable query (a command / DDL, unparsable text, or a statement batch).
     *
     * The forwarding FE uses the key to carry only the SESSION baselines the forwarded
     * statement could actually match (see SPMForwardedSession.serializeForStatement):
     * the master REBUILDS every carried row before it even classifies the statement
     * (each bind and plan text is re-parsed), so the unfiltered payload let a large
     * session store add that many parses to EVERY forwarded statement - outside
     * spm_rewrite_timeout_ms, which only bounds the planner side.
     *
     * An EXPLAIN of a query gets a key too: the rewrite classifies the very plan the
     * ExplainCommand wraps (ExplainCommand.run hands getLogicalPlan to
     * tryRewritePlan), so leaving the command unwrapped made every EXPLAIN carry the
     * WHOLE session store while the query itself carried one row - the very cost this
     * key exists to remove. EXPLAIN ANALYZE / an EXPLAIN of a command stay null: no
     * baseline can ever apply to them.
     *
     * The key is computed exactly like the rewrite's: the same parse mode, the same
     * namespace qualification (the statement's catalog / database travel with the
     * forwarded request, so the master qualifies with the same names) and the same
     * value-free digest.
     *
     * The parse mode is the one the statement's TEXT was written for: the mode captured
     * before its own SET_VAR(sql_mode=...) hint overwrote the session's (see
     * StatementContext.getSpmOriginSqlMode). Reading the session mode instead computed
     * the key under a mode the statement's text was never parsed with - a query whose
     * hint turned PIPES_AS_CONCAT on produced a different digest here than the rewrite
     * had matched, so the forwarded statement carried the wrong (or no) session rows.
     *
     * Parameter ctx: the forwarding statement's context (may be null in tests)
     * Parameter sql: the statement text
     * Returns: the digest plus its structural hash, or null when no baseline can apply
     */
    public static Pair<String, Long> queryMatchKey(ConnectContext ctx, String sql) {
        try {
            LogicalPlan plan = parseQueryWithSqlMode(originSqlMode(ctx), sql,
                    "SPM query match key needs a query: " + sql);
            LogicalPlan matchPlan = SPMPlanTreeSupport.namespaceQualified(plan,
                    captureCatalogName(ctx), captureDatabaseName(ctx));
            String digest = matchPlan.toSpmDigest();
            return Pair.of(digest, SPMUtils.hashOf(digest));
        } catch (Throwable t) {
            LOG.debug("SPM cannot compute the match key of a forwarded statement ({});"
                    + " its session baselines are carried unfiltered", t.getMessage());
            return null;
        }
    }

    /**
     * Returns the statement's recorded parser mode. A direct/internal parse without a recorded mode uses
     * the current mode instead. Batch parsing records a mode even for unhinted statements, because an earlier
     * statement's SET_VAR can already have changed the live session.
     */
    public static long originSqlMode(ConnectContext ctx) {
        if (ctx == null) {
            return SqlModeHelper.currentMode();
        }
        StatementContext statementContext = ctx.getStatementContext();
        long captured = statementContext == null ? -1 : statementContext.getSpmOriginSqlMode();
        return captured < 0 ? SqlModeHelper.currentMode() : captured;
    }

    private static String canonicalSqlDigest(ConnectContext ctx, String sql, String side) {
        try {
            final long creatorMode = SqlModeHelper.currentMode();
            Plan plan = SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(sql, creatorMode);
            if (!(plan instanceof LogicalPlan) || plan instanceof Command) {
                return "";
            }
            return SPMPlanTreeSupport.namespaceQualified((LogicalPlan) plan, captureCatalogName(ctx),
                    captureDatabaseName(ctx)).toSpmDigest();
        } catch (Throwable t) {
            LOG.debug("SPM cannot precompute the canonical {} digest of a forwarded"
                    + " CREATE ({}); the confirmation falls back to the raw identity"
                    + " checks", side, t.getMessage());
            return "";
        }
    }

    private static void rejectMaterializedViewHints(Plan plan) throws AnalysisException {
        if (SPMPlanTreeSupport.anySelectHint(plan, SelectHintUseMv.class::isInstance)) {
            throw new AnalysisException("SPM does not support USE_MV or NO_USE_MV hints in baseline or plan SQL");
        }
    }

    private static LogicalPlan parseManualPlan(long creatorMode, String sql, LogicalPlan bind) throws UserException {
        Plan plan = SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(sql, creatorMode);
        if (!(plan instanceof LogicalPlan) || plan instanceof Command) {
            throw new AnalysisException("SPM planSql must be a SELECT statement: " + sql);
        }
        rejectMaterializedViewHints(plan);
        if (!SPMPlanTreeSupport.manualSettingsMatch(bind, plan)) {
            throw new AnalysisException("SPM WITH SET_VAR must repeat assignments from the bind SQL"
                    + " with the same values");
        }
        // The session already contains all BIND settings. Reapplying a subset can re-run a custom setter.
        return SPMPlanTreeSupport.stripSetVarHints((LogicalPlan) plan);
    }

    /** Parses a single SQL text into an unbound logical plan (rejects non-SELECT). */
    private static LogicalPlan parseSelect(String sql, String errorMessage) throws UserException {
        Plan parsed = new NereidsParser().parseSingle(sql);
        if (!(parsed instanceof LogicalPlan) || parsed instanceof Command) {
            throw new AnalysisException(errorMessage);
        }
        return (LogicalPlan) parsed;
    }

    /**
     * Parses one statement text into the plan the REWRITE would classify: a plain SELECT,
     * or the QUERY an EXPLAIN wraps (the very plan ExplainCommand.run hands to
     * tryRewritePlan). A DDL command, an EXPLAIN of a command (EXPLAIN ANALYZE /
     * EXPLAIN INSERT...) and a statement batch are rejected exactly like before.
     */
    private static LogicalPlan parseQueryOrExplainedQuery(String sql, String errorMessage)
            throws UserException {
        Plan parsed = new NereidsParser().parseSingle(sql);
        if (parsed instanceof ExplainCommand) {
            parsed = ((ExplainCommand) parsed).getLogicalPlan();
        }
        if (!(parsed instanceof LogicalPlan) || parsed instanceof Command) {
            throw new AnalysisException(errorMessage);
        }
        return (LogicalPlan) parsed;
    }

    /**
     * Parses a query or explained query under the supplied SQL-mode read override. SET_VAR hints still
     * update the real session; only mode reads during this parse are fixed.
     */
    private static LogicalPlan parseQueryWithSqlMode(long creatorMode, String sql,
            String errorMessage) throws UserException {
        final UserException[] failure = new UserException[1];
        final LogicalPlan[] result = new LogicalPlan[1];
        SqlModeHelper.withSqlMode(creatorMode, () -> {
            try {
                result[0] = parseQueryOrExplainedQuery(sql, errorMessage);
            } catch (UserException e) {
                failure[0] = e;
            }
            return null;
        });
        if (failure[0] != null) {
            throw failure[0];
        }
        return result[0];
    }

    /**
     * Parses one SELECT under the supplied SQL-mode read override. CREATE uses the same override for
     * both inputs, even when the first input's SET_VAR changes the live session before the second parse.
     * This method does not suppress SET_VAR assignments or restore session variables.
     */
    private static LogicalPlan parseSelectWithSqlMode(long creatorMode, String sql,
            String errorMessage) throws UserException {
        final UserException[] failure = new UserException[1];
        final LogicalPlan[] result = new LogicalPlan[1];
        SqlModeHelper.withSqlMode(creatorMode, () -> {
            try {
                result[0] = parseSelect(sql, errorMessage);
            } catch (UserException e) {
                failure[0] = e;
            }
            return null;
        });
        if (failure[0] != null) {
            throw failure[0];
        }
        return result[0];
    }

    /** Rebuild just the matching tree. Only BIND is user text and needs the creation parser mode. */
    public static LogicalPlan rebuildParameterizedBindPlan(String bindSql, long creatorSqlMode) {
        return parameterizeWholeTree(new SPMPlaceholderBuilder(), parseStoredSelect(bindSql, creatorSqlMode));
    }

    private static LogicalPlan parseStoredSelect(String sql, long sqlMode) {
        long mode = (sqlMode & SqlModeHelper.MODE_ALLOWED_MASK) == 0
                ? SqlModeHelper.MODE_DEFAULT : (sqlMode & SqlModeHelper.MODE_ALLOWED_MASK);
        Plan parsed = SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(sql, mode);
        if (!(parsed instanceof LogicalPlan) || parsed instanceof Command) {
            throw new RuntimeException("SPM stored SQL is not a SELECT statement: " + sql);
        }
        return (LogicalPlan) parsed;
    }
}
