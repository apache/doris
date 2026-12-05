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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.expression.ExpressionRuleType;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.SessionVariable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * SPMOptimizer tests: the SPM excluded-rule set and the whitelist builder.
 *
 * Rule names used to build the statement's capture mask must resolve to RuleType values.
 * The mask is independent of the live enable_nereids_rules session variable.
 */
public class SPMOptimizerTest {

    @Test
    public void testAllExplicitRuleNamesValid() {
        for (String ruleName : SPMOptimizer.SPM_EXCLUDED_RULE_NAMES) {
            Assertions.assertDoesNotThrow(() -> RuleType.valueOf(ruleName),
                    "SPM excluded rule must be a valid RuleType name: " + ruleName);
        }
    }

    /**
     * A declared UNIQUE key feeds DataTrait FDs, so ORDER BY key
     * elimination can collapse "ORDER BY a, b LIMIT 1" to "ORDER BY a LIMIT 1" and the
     * frozen SQL keeps the reduced order. Dropping the declaration changes no value the
     * fingerprint hashes - the rule must stay excluded.
     */
    @Test
    public void testOrderByKeyEliminationIsExcluded() {
        Assertions.assertTrue(
                SPMOptimizer.SPM_EXCLUDED_RULE_NAMES.contains("ELIMINATE_ORDER_BY_KEY"),
                "the UK-driven ORDER BY reduction is not fingerprinted and must be excluded");
    }

    /**
     * ELIMINATE_GROUP_BY rewrites a GROUP BY into a row-wise projection on
     * a DECLARED UNIQUE key (DataTrait uniqueness the constraint feeds, which
     * schemaFingerprint does not capture). After DROP CONSTRAINT + a duplicate-key insert
     * the original query returns one summed row while the frozen replay would return two
     * unsummed rows - same uniqueness family as the already-excluded _KEY rules.
     */
    @Test
    public void testUniquenessDrivenGroupByEliminationIsExcluded() throws Exception {
        Assertions.assertTrue(SPMOptimizer.getSpmExcludedRuleNames().contains("ELIMINATE_GROUP_BY"),
                "the UNIQUE-key GROUP BY elimination is not fingerprinted and must be excluded");
        Set<String> names = new HashSet<>(List.of(SPMOptimizer.buildSpmEnabledRules("").split(",")));
        Assertions.assertFalse(names.contains("ELIMINATE_GROUP_BY"),
                "the rule must not be whitelisted for baseline creation");
    }

    /**
     * OLAP_SCAN_PARTITION_PRUNE freezes the CURRENT partition set (it can
     * even emit an empty relation, decompiled as WHERE FALSE), while an ADD PARTITION
     * changes nothing schemaFingerprint hashes - the frozen baseline then keeps returning
     * zero rows instead of the new partition's rows. Excluded together with
     * PRUNE_EMPTY_PARTITION; the frozen SQL carries no partition pin for a pruned scan,
     * so the replay re-derives the selection.
     */
    @Test
    public void testPartitionPruningIsExcludedFromBaselineCreation() throws Exception {
        Assertions.assertTrue(
                SPMOptimizer.getSpmExcludedRuleNames().contains("OLAP_SCAN_PARTITION_PRUNE"),
                "state-dependent partition pruning must be excluded");
        Set<String> names = new HashSet<>(List.of(SPMOptimizer.buildSpmEnabledRules("").split(",")));
        Assertions.assertFalse(names.contains("OLAP_SCAN_PARTITION_PRUNE"),
                "the rule must not be whitelisted for baseline creation");
        Assertions.assertFalse(names.contains("PRUNE_EMPTY_PARTITION"),
                "its sibling stays excluded as before");
    }

    @Test
    public void testMaterializedViewRulesEnumerated() {
        List<String> mvRules = SPMOptimizer.getMaterializedViewRuleNames();
        // The whole MATERIALIZE_VIEW family must be covered, e.g. at least one
        // representative rule and no empty set
        Assertions.assertFalse(mvRules.isEmpty());
        Assertions.assertTrue(mvRules.contains("MATERIALIZED_VIEW_PROJECT_JOIN"));
        for (String ruleName : mvRules) {
            Assertions.assertDoesNotThrow(() -> RuleType.valueOf(ruleName),
                    "Enumerated MV rule must be a valid RuleType name: " + ruleName);
        }
        // every enumerated name really is a materialized view rule
        for (String ruleName : mvRules) {
            Assertions.assertTrue(RuleType.valueOf(ruleName).isMaterializedViewRule(),
                    ruleName + " should be a materialized view rule");
        }
    }

    @Test
    public void testGetSpmExcludedRuleNamesDeduplicates() {
        List<String> all = SPMOptimizer.getSpmExcludedRuleNames();
        Set<String> unique = new HashSet<>(all);
        Assertions.assertEquals(all.size(), unique.size(),
                "getSpmExcludedRuleNames must be deduplicated");
        // MV family is included
        Assertions.assertTrue(all.contains("MATERIALIZED_VIEW_PROJECT_JOIN"));
    }

    /**
     * ELIMINATE_LIMIT is registered in the same rule class as
     * ELIMINATE_LIMIT_ON_ONE_ROW_RELATION; excluding only the former let a baseline for
     * "SELECT 1 LIMIT 1" freeze the one-row child WITHOUT its limit, while
     * "SELECT 1 LIMIT 0" shares its digest (top-level limit values are deliberately
     * ignored during matching) and the replay returned one row instead of none.
     */
    @Test
    public void testOneRowRelationLimitSiblingRuleIsExcluded() throws Exception {
        Assertions.assertTrue(SPMOptimizer.getSpmExcludedRuleNames()
                        .contains("ELIMINATE_LIMIT_ON_ONE_ROW_RELATION"),
                "the one-row-relation LIMIT sibling must be excluded together with ELIMINATE_LIMIT");
        Set<String> names = new HashSet<>(List.of(SPMOptimizer.buildSpmEnabledRules("").split(",")));
        Assertions.assertFalse(names.contains("ELIMINATE_LIMIT_ON_ONE_ROW_RELATION"),
                "the sibling rule must not be whitelisted for baseline creation");
    }

    @Test
    public void testBuildSpmEnabledRulesIsWhitelist() throws Exception {
        String enabled = SPMOptimizer.buildSpmEnabledRules("");
        Set<String> names = new HashSet<>(List.of(enabled.split(",")));
        // every SPM-excluded rule is outside the whitelist
        for (String excluded : SPMOptimizer.getSpmExcludedRuleNames()) {
            Assertions.assertFalse(names.contains(excluded),
                    "excluded rule must not be whitelisted: " + excluded);
        }
        // every other RuleType is whitelisted, including the never-gated checks
        Assertions.assertEquals(
                RuleType.values().length - SPMOptimizer.getSpmExcludedRuleNames().size(),
                names.size());
        Assertions.assertTrue(names.contains("CHECK_PRIVILEGES"));
        Assertions.assertTrue(names.contains("CHECK_ROW_POLICY"));
    }

    @Test
    public void testBuildSpmEnabledRulesIntersectsOriginal() throws Exception {
        // the session whitelist is preserved: intersection, normalized (trim / upper case)
        String enabled = SPMOptimizer.buildSpmEnabledRules(" check_privileges , infer_predicates ");
        // INFER_PREDICATES is SPM-excluded, CHECK_PRIVILEGES is allowed
        Assertions.assertEquals("CHECK_PRIVILEGES", enabled);
    }

    @Test
    public void testBuildSpmEnabledRulesRejectsUnknownAndEmptyIntersection() {
        // unknown rule name -> explicit failure (the whitelist is parsed with RuleType.valueOf)
        Assertions.assertThrows(AnalysisException.class,
                () -> SPMOptimizer.buildSpmEnabledRules("NOT_A_RULE"));
        // a session whitelist of only SPM-excluded rules leaves no rule to run
        Assertions.assertThrows(AnalysisException.class,
                () -> SPMOptimizer.buildSpmEnabledRules("SALT_JOIN"));
    }

    @Test
    public void testWhitelistMaskEqualsExcludedRuleMask() throws Exception {
        // The SPM mask (installed on the private statement context of a baseline-creation
        // statement) vs the equivalent disable list: the statement-level forbidden mask
        // must be IDENTICAL, i.e. baseline creation is semantically unchanged.
        SessionVariable disableBased = new SessionVariable();
        disableBased.setDisableNereidsRules(String.join(",", SPMOptimizer.getSpmExcludedRuleNames()));
        BitSet disableMask = new StatementContext().getOrCacheDisableRules(disableBased);

        StatementContext spmContext = new StatementContext();
        spmContext.setSpmExcludedRules(SPMOptimizer.buildSpmExcludedRuleMask(""));
        BitSet whitelistMask = spmContext.getOrCacheDisableRules(new SessionVariable());

        Assertions.assertEquals(disableMask, whitelistMask,
                "the SPM mask must forbid exactly the same rules as the disable list");

        // the engine-essential checks are never gated, even when the whitelist is tiny
        StatementContext tinyContext = new StatementContext();
        tinyContext.setSpmExcludedRules(SPMOptimizer.buildSpmExcludedRuleMask(
                RuleType.CHECK_PRIVILEGES.name()));
        BitSet tinyMask = tinyContext.getOrCacheDisableRules(new SessionVariable());
        Assertions.assertFalse(tinyMask.get(RuleType.CHECK_PRIVILEGES.ordinal()));
        Assertions.assertFalse(tinyMask.get(RuleType.CHECK_ROW_POLICY.ordinal()));
        Assertions.assertTrue(tinyMask.get(RuleType.INFER_PREDICATES.ordinal()));
    }

    // ==================== the public variable keeps its inert planning behavior ====================

    /**
     * The SPM rule mask lives on the baseline-creation statement's private context only.
     * enable_nereids_rules must keep its established behavior: setting it does NOT forbid
     * the rules outside the list, otherwise an existing session such as
     * set enable_nereids_rules='ELIMINATE_GROUP_BY_KEY_BY_UNIFORM' would disable every
     * binding and physical implementation rule for ordinary SELECTs (even BINDING_RELATION).
     */
    @Test
    public void testEnableNereidsRulesDoesNotMaskOrdinaryStatements() {
        SessionVariable session = new SessionVariable();
        session.setEnableNereidsRules("ELIMINATE_GROUP_BY_KEY_BY_UNIFORM");
        BitSet mask = new StatementContext().getOrCacheDisableRules(session);
        Assertions.assertFalse(mask.get(RuleType.BINDING_RELATION.ordinal()),
                "binding must stay enabled for an ordinary statement");
        Assertions.assertFalse(mask.get(RuleType.LOGICAL_PROJECT_TO_PHYSICAL_PROJECT_RULE.ordinal()),
                "implementation rules must stay enabled for an ordinary statement");
        Assertions.assertEquals(session.getDisableNereidsRules(), mask,
                "the statement mask is exactly the disable list again");
    }

    // ==================== protected SET_VAR hints in nested plans (#3) ====================

    /**
     * A protected SET_VAR hint must be rejected wherever it sits. A hint inside a CTE
     * definition or a subquery is applied by EliminateLogicalSelectHint AFTER the SPM
     * CTE / TopN serialization overrides were installed, so the pre-scan must follow the
     * plans held outside children() (extraPlans() / SubqueryExpr.queryPlan) - otherwise
     * the frozen plan could be produced without those guards.
     */
    @Test
    public void testProtectedSetVarHintsInNestedPlansAreRejected() {
        // hint parsing records the SET_VAR once-in-SQL marker on the statement context,
        // so a thread-local ConnectContext must be available while parsing
        try (MockedStatic<ConnectContext> mockedConnectContext =
                Mockito.mockStatic(ConnectContext.class)) {
            ConnectContext ctx = new ConnectContext();
            ctx.setSessionVariable(new SessionVariable());
            ctx.setStatementContext(new StatementContext(ctx, new OriginStatement("", 0)));
            mockedConnectContext.when(ConnectContext::get).thenReturn(ctx);

            LogicalPlan ctePlan = (LogicalPlan) new NereidsParser().parseSingle(
                    "WITH c AS (SELECT /*+ SET_VAR(enable_nereids_rules='') */ k FROM t1)"
                            + " SELECT k FROM c");
            Assertions.assertThrows(AnalysisException.class,
                    () -> SPMOptimizer.rejectProtectedSetVarHints(ctePlan),
                    "a protected hint inside a CTE body must be rejected");

            LogicalPlan subqueryPlan = (LogicalPlan) new NereidsParser().parseSingle(
                    "SELECT k FROM t1 WHERE k IN"
                            + " (SELECT /*+ SET_VAR(topn_lazy_materialization_threshold=1) */"
                            + " k FROM t2)");
            Assertions.assertThrows(AnalysisException.class,
                    () -> SPMOptimizer.rejectProtectedSetVarHints(subqueryPlan),
                    "a protected hint inside a subquery must be rejected");

            // a nested hint that targets an UNPROTECTED variable stays allowed
            LogicalPlan allowed = (LogicalPlan) new NereidsParser().parseSingle(
                    "WITH c AS (SELECT /*+ SET_VAR(parallel_pipeline_task_num=1) */ k FROM t1)"
                            + " SELECT k FROM c");
            Assertions.assertDoesNotThrow(() -> SPMOptimizer.rejectProtectedSetVarHints(allowed));
        }
    }

    // ====================: the nested statement context is closed ====================

    @Test
    public void testCaptureFlagRestoresOuterStateOnNestedSuccessAndFailure() throws Exception {
        ConnectContext ctx = new ConnectContext();
        ctx.setSessionVariable(new SessionVariable());
        ctx.setThreadLocalInfo();
        StatementContext outer = new StatementContext(ctx, new OriginStatement("SELECT 1", 0));
        ctx.setStatementContext(outer);
        LogicalPlan plan = (LogicalPlan) new NereidsParser().parseSingle("SELECT 1");
        try (MockedConstruction<NereidsPlanner> mocked = Mockito.mockConstruction(
                NereidsPlanner.class, (planner, construction) -> Mockito
                        .when(planner.planWithLock(Mockito.any(), Mockito.any(), Mockito.any()))
                        .thenAnswer(invocation -> {
                            Assertions.assertTrue(SPMOptimizer.isCaptureInProgress());
                            if (construction.getCount() == 1) {
                                Assertions.assertTrue(SPMOptimizer.isFreezeCaptureInProgress());
                                BitSet disabled = new BitSet();
                                BitSet captureMask = SPMOptimizer.freezeExpressionRuleMask(disabled);
                                Assertions.assertTrue(captureMask.get(ExpressionRuleType.SIMPLIFY_ARITHMETIC.type()));
                                Assertions.assertTrue(captureMask.get(
                                        ExpressionRuleType.IN_PREDICATE_EXTRACT_NON_CONSTANT.type()));
                                Assertions.assertTrue(captureMask.get(
                                        ExpressionRuleType.SIMPLIFY_IN_PREDICATE.type()));
                                Assertions.assertTrue(captureMask.get(
                                        ExpressionRuleType.NULL_SAFE_EQUAL_TO_EQUAL.type()));
                                Assertions.assertTrue(disabled.isEmpty());
                                SPMOptimizer.optimize(ctx, plan, "SELECT 1", false);
                                Assertions.assertTrue(SPMOptimizer.isFreezeCaptureInProgress());
                                Assertions.assertTrue(SPMOptimizer.isCaptureInProgress(),
                                        "nested success must preserve the outer capture");
                                IllegalStateException failure = Assertions.assertThrows(IllegalStateException.class,
                                        () -> SPMOptimizer.optimize(ctx, plan, "SELECT 1"));
                                Assertions.assertEquals("inner capture failed", failure.getMessage());
                                Assertions.assertTrue(SPMOptimizer.isCaptureInProgress(),
                                        "nested failure must preserve the outer capture");
                            } else if (construction.getCount() == 2) {
                                Assertions.assertFalse(SPMOptimizer.isFreezeCaptureInProgress());
                                BitSet disabled = new BitSet();
                                Assertions.assertSame(disabled, SPMOptimizer.freezeExpressionRuleMask(disabled));
                            } else if (construction.getCount() == 3) {
                                Assertions.assertTrue(SPMOptimizer.isFreezeCaptureInProgress());
                                throw new IllegalStateException("inner capture failed");
                            }
                            return Mockito.mock(PhysicalPlan.class);
                        }))) {
            Assertions.assertFalse(SPMOptimizer.isCaptureInProgress());
            Assertions.assertFalse(SPMOptimizer.isFreezeCaptureInProgress());
            SPMOptimizer.optimize(ctx, plan, "SELECT 1");
            Assertions.assertEquals(3, mocked.constructed().size());
            Assertions.assertSame(outer, ctx.getStatementContext());
            Assertions.assertFalse(SPMOptimizer.isCaptureInProgress());
            Assertions.assertFalse(SPMOptimizer.isFreezeCaptureInProgress());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testRegistryEpochCoversDependencyAndSafetyScans() throws Exception {
        ConnectContext ctx = new ConnectContext();
        ctx.setSessionVariable(new SessionVariable());
        ctx.setThreadLocalInfo();
        ctx.getSessionVariable().setEnableSqlCache(false);
        String sql = "SELECT f()";
        ctx.setStatementContext(new StatementContext(ctx, new OriginStatement(sql, 0)));
        LogicalPlan plan = (LogicalPlan) new NereidsParser().parseSingle(sql);
        AtomicLong epoch = new AtomicLong(8);
        FunctionRegistry registry = Mockito.mock(FunctionRegistry.class);
        Mockito.when(registry.getUdfModifyVersion()).thenAnswer(invocation -> epoch.get());
        Mockito.when(registry.getName2BuiltinBuilders()).thenReturn(new java.util.HashMap<>());
        Mockito.when(registry.findUdfBuilder(Mockito.any(), Mockito.eq("f")))
                .thenAnswer(invocation -> {
                    // A definition can change while the dependency/safety scans are running,
                    // even if the final dependency entries are identical.
                    epoch.set(9);
                    return List.of();
                });
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class);
                MockedConstruction<NereidsPlanner> planners = Mockito.mockConstruction(
                        NereidsPlanner.class, (planner, construction) -> Mockito
                                .when(planner.planWithLock(Mockito.any(), Mockito.any(), Mockito.any()))
                                .thenReturn(Mockito.mock(PhysicalPlan.class)))) {
            Env env = Mockito.mock(Env.class);
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getFunctionRegistry()).thenReturn(registry);
            SPMOptimizer.OptimizeResult result = SPMOptimizer.optimize(ctx, plan, sql);
            Assertions.assertEquals(1, planners.constructed().size());
            Assertions.assertEquals(8L, result.getFunctionRegistryVersion());
            Assertions.assertThrows(IllegalStateException.class,
                    () -> SPMPlanTreeSupport.schemaFingerprintForCreateFromLockedEntries(
                            ctx, plan, sql, Map.of(), result.getBindFunctionDependencies(),
                            result.getFunctionRegistryVersion()),
                    "even if the dependency entries agree, a moving registry must not certify capture");
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testComparisonCoercionSurvivesCastRebuild() {
        DecimalV3Type sourceType = DecimalV3Type.createDecimalV3Type(24, 10);
        DecimalV3Literal source = new DecimalV3Literal(sourceType, new BigDecimal("2.0000000000"));
        Cast coercion = new Cast(source, DoubleType.INSTANCE).withSpmComparisonCoercion();
        Assertions.assertNotEquals(new Cast(source, DoubleType.INSTANCE), coercion);
        Assertions.assertTrue(coercion.withChildren(List.of(source)).isSpmComparisonCoercion());
        Assertions.assertTrue(coercion.withTargetType(sourceType).isSpmComparisonCoercion());
        Assertions.assertFalse(coercion.foldable());
    }

    /**
     * The nested statement context installed while the baseline plan is produced OWNS
     * everything the nested plan registered on it - the connector scope an external (e.g.
     * Iceberg) bind installed through it (table-cache lease / tracked tables, released only
     * by close()) and its planner resources. The outer statement's own teardown later closes
     * only the OUTER context the session carries, so BOTH a successful and a FAILING nested
     * plan must close the nested one.
     */
    @Test
    public void testNestedStatementContextIsClosedOnSuccessAndFailure() throws Exception {
        ConnectContext ctx = new ConnectContext();
        ctx.setSessionVariable(new SessionVariable());
        ctx.setThreadLocalInfo();
        StatementContext outer = new StatementContext(ctx, new OriginStatement("SELECT 1", 0));
        ctx.setStatementContext(outer);
        LogicalPlan plan = (LogicalPlan) new NereidsParser().parseSingle("SELECT 1");
        Class<StatementContext> captureType = (Class<StatementContext>) Class.forName(
                SPMOptimizer.class.getName() + "$CaptureStatementContext");
        try (MockedConstruction<StatementContext> contexts = Mockito.mockConstruction(captureType)) {
            // SUCCESS: the mocked planner returns a physical plan, so optimize() returns
            try (MockedConstruction<NereidsPlanner> mocked = Mockito.mockConstruction(
                    NereidsPlanner.class, (planner, construction) -> Mockito
                            .when(planner.planWithLock(Mockito.any(), Mockito.any(), Mockito.any()))
                            .thenAnswer(invocation -> {
                                Assertions.assertTrue(SPMOptimizer.isCaptureInProgress());
                                return Mockito.mock(PhysicalPlan.class);
                            }))) {
                SPMOptimizer.optimize(ctx, plan, "SELECT 1");
                Assertions.assertFalse(SPMOptimizer.isCaptureInProgress());
                Assertions.assertEquals(1, mocked.constructed().size(),
                        "the nested plan runs on its own planner");
            }
            Assertions.assertEquals(1, contexts.constructed().size(),
                    "one nested statement context per optimization");
            Mockito.verify(contexts.constructed().get(0)).close();
            Assertions.assertSame(outer, ctx.getStatementContext(),
                    "the outer context is restored");

            // FAILURE: the nested plan throws; the context must still be closed and the
            // failure must propagate unchanged
            try (MockedConstruction<NereidsPlanner> mocked = Mockito.mockConstruction(
                    NereidsPlanner.class, (planner, construction) -> Mockito
                            .when(planner.planWithLock(Mockito.any(), Mockito.any(), Mockito.any()))
                            .thenAnswer(invocation -> {
                                Assertions.assertTrue(SPMOptimizer.isCaptureInProgress());
                                throw new IllegalStateException("nested plan failed");
                            }))) {
                IllegalStateException failure = Assertions.assertThrows(IllegalStateException.class,
                        () -> SPMOptimizer.optimize(ctx, plan, "SELECT 1"),
                        "the nested failure must not be swallowed");
                Assertions.assertEquals("nested plan failed", failure.getMessage());
                Assertions.assertFalse(SPMOptimizer.isCaptureInProgress());
            }
            Assertions.assertEquals(2, contexts.constructed().size(),
                    "the failing optimization still created its own nested context");
            Mockito.verify(contexts.constructed().get(1)).close();
            Assertions.assertSame(outer, ctx.getStatementContext(),
                    "the outer context is restored on the failure path as well");
        } finally {
            ConnectContext.remove();
        }
    }
}
