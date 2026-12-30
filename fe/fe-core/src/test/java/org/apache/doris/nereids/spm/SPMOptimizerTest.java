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
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.expression.ExpressionRuleType;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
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
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/** Capture exclusions, statement settings and replay validation. */
public class SPMOptimizerTest {

    @Test
    public void testAllExplicitRuleNamesValid() {
        Assertions.assertEquals(48, Set.copyOf(SPMOptimizer.CAPTURE_EXCLUSIONS).size());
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
                SPMOptimizer.CAPTURE_EXCLUSIONS.contains(RuleType.ELIMINATE_ORDER_BY_KEY),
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
    public void testUniquenessDrivenGroupByEliminationIsExcluded() {
        Assertions.assertTrue(SPMOptimizer.buildSpmExcludedRuleMask().get(RuleType.ELIMINATE_GROUP_BY.type()),
                "the UNIQUE-key GROUP BY elimination is not fingerprinted and must be excluded");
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
    public void testPartitionPruningIsExcludedFromBaselineCreation() {
        BitSet mask = SPMOptimizer.buildSpmExcludedRuleMask();
        Assertions.assertTrue(mask.get(RuleType.OLAP_SCAN_PARTITION_PRUNE.type()));
        Assertions.assertTrue(mask.get(RuleType.PRUNE_EMPTY_PARTITION.type()));
    }

    @Test
    public void testCaptureMaskContainsExactlyExplicitAndMaterializedViewRules() {
        BitSet mask = SPMOptimizer.buildSpmExcludedRuleMask();
        for (RuleType rule : RuleType.values()) {
            boolean excluded = rule.isMaterializedViewRule() || SPMOptimizer.CAPTURE_EXCLUSIONS.contains(rule);
            Assertions.assertEquals(excluded, mask.get(rule.type()), rule.name());
        }
        Assertions.assertFalse(mask.get(RuleType.CHECK_PRIVILEGES.type()));
        Assertions.assertFalse(mask.get(RuleType.CHECK_ROW_POLICY.type()));
        Assertions.assertFalse(mask.get(RuleType.ELIMINATE_LOGICAL_SELECT_HINT.type()));
        Assertions.assertFalse(mask.get(RuleType.PUSH_PROJECT_THROUGH_UNION.type()));
        Assertions.assertTrue(mask.get(RuleType.MERGE_SET_OPERATION.type()));
        Assertions.assertFalse(mask.get(RuleType.INFER_PREDICATES.type()));
        Assertions.assertFalse(mask.get(RuleType.ELIMINATE_AGG_CASE_WHEN.type()));
        Assertions.assertFalse(mask.get(RuleType.JOIN_EXTRACT_OR_FROM_CASE_WHEN.type()));
    }

    @Test
    public void testFreezeOnlyRulesDoNotLeakIntoAnotherCapture() {
        BitSet mask = SPMOptimizer.buildSpmExcludedRuleMask();
        Assertions.assertTrue(mask.get(RuleType.PUSH_LIMIT_THROUGH_UNION.type()));
        mask.clear();
        Assertions.assertTrue(SPMOptimizer.buildSpmExcludedRuleMask()
                .get(RuleType.PUSH_LIMIT_THROUGH_UNION.type()));
    }

    /**
     * ELIMINATE_LIMIT is registered in the same rule class as
     * ELIMINATE_LIMIT_ON_ONE_ROW_RELATION; excluding only the former let a baseline for
     * "SELECT 1 LIMIT 1" freeze the one-row child WITHOUT its limit, while
     * "SELECT 1 LIMIT 0" shares its digest (top-level limit values are deliberately
     * ignored during matching) and the replay returned one row instead of none.
     */
    @Test
    public void testOneRowRelationLimitSiblingRuleIsExcluded() {
        Assertions.assertTrue(SPMOptimizer.buildSpmExcludedRuleMask()
                .get(RuleType.ELIMINATE_LIMIT_ON_ONE_ROW_RELATION.type()));
    }

    @Test
    public void testOnlyDisableRulesInvalidatesTheStatementMask() {
        SessionVariable session = new SessionVariable();
        StatementContext context = new StatementContext();
        context.setSpmExcludedRules(SPMOptimizer.buildSpmExcludedRuleMask());
        BitSet first = context.getOrCacheDisableRules(session);
        session.enableNereidsRules = "NOT_A_RULE";
        context.invalidCache(SessionVariable.ENABLE_NEREIDS_RULES);
        Assertions.assertSame(first, context.getOrCacheDisableRules(session));

        session.setDisableNereidsRules("MERGE_FILTERS");
        context.invalidCache(SessionVariable.DISABLE_NEREIDS_RULES);
        BitSet updated = context.getOrCacheDisableRules(session);
        Assertions.assertFalse(first.get(RuleType.MERGE_FILTERS.type()));
        Assertions.assertTrue(updated.get(RuleType.MERGE_FILTERS.type()));
        Assertions.assertTrue(updated.get(RuleType.SALT_JOIN.type()));
        Assertions.assertFalse(session.getDisableNereidsRules().get(RuleType.SALT_JOIN.type()));
    }

    @Test
    public void testEnableNereidsRulesDoesNotMaskOrdinaryStatements() {
        SessionVariable session = new SessionVariable();
        session.enableNereidsRules = "ELIMINATE_GROUP_BY_KEY_BY_UNIFORM";
        BitSet mask = new StatementContext().getOrCacheDisableRules(session);
        Assertions.assertFalse(mask.get(RuleType.BINDING_RELATION.ordinal()),
                "binding must stay enabled for an ordinary statement");
        Assertions.assertFalse(mask.get(RuleType.LOGICAL_PROJECT_TO_PHYSICAL_PROJECT_RULE.ordinal()),
                "implementation rules must stay enabled for an ordinary statement");
        Assertions.assertEquals(session.getDisableNereidsRules(), mask,
                "the statement mask is exactly the disable list again");
    }

    @Test
    public void testCaptureUsesLogicalTopNThresholdFromHints() throws Exception {
        ConnectContext ctx = new ConnectContext();
        SessionVariable session = new SessionVariable();
        session.enableNereidsRules = "ELIMINATE_GROUP_BY_KEY_BY_UNIFORM";
        session.enableCTEMaterialize = false;
        session.inlineCTEReferencedThreshold = 5;
        session.cteInlineMode = 0;
        session.setTopNLazyMaterializationThreshold(8);
        session.setTimeZone("+00:00");
        ctx.setSessionVariable(session);
        ctx.setStatementContext(new StatementContext(ctx, null));
        ctx.setThreadLocalInfo();
        String sql = "WITH c AS (SELECT /*+ SET_VAR(ENABLE_CTE_MATERIALIZE=false,"
                + " inline_cte_referenced_threshold=7, cte_inline_mode=0, time_zone='+02:00') */ 1 AS k)"
                + " SELECT k FROM c WHERE k IN (SELECT /*+ SET_VAR(topn_lazy_materialization_threshold=1,"
                + " enable_nereids_rules='ELIMINATE_ORDER_BY_KEY') */ 1)";
        try (MockedConstruction<NereidsPlanner> mocked = Mockito.mockConstruction(
                NereidsPlanner.class, (planner, construction) -> Mockito
                        .when(planner.planWithLock(Mockito.any(), Mockito.any(), Mockito.any()))
                        .thenAnswer(invocation -> {
                            // Apply the original hints just as EliminateLogicalSelectHint does during analysis.
                            List<SelectHintSetVar> hints = new ArrayList<>();
                            SPMPlanTreeSupport.<RuntimeException>walkPlans(invocation.getArgument(0), node -> {
                                if (node instanceof LogicalSelectHint) {
                                    ((LogicalSelectHint<?>) node).getHints().stream()
                                            .filter(SelectHintSetVar.class::isInstance)
                                            .map(SelectHintSetVar.class::cast).forEach(hints::add);
                                }
                            });
                            Assertions.assertEquals(8, SessionVariable.getTopNLazyMaterializationThreshold());
                            Assertions.assertEquals(2, hints.size());
                            hints.forEach(hint -> hint.applyToStatement(ctx.getStatementContext()));
                            Assertions.assertFalse(session.enableCTEMaterialize);
                            Assertions.assertEquals(7, session.inlineCTEReferencedThreshold);
                            Assertions.assertEquals(0, session.cteInlineMode);
                            Assertions.assertEquals(1, SessionVariable.getTopNLazyMaterializationThreshold());
                            Assertions.assertEquals("ELIMINATE_ORDER_BY_KEY", session.enableNereidsRules);
                            BitSet mask = ctx.getStatementContext().getOrCacheDisableRules(session);
                            Assertions.assertTrue(mask.get(RuleType.ELIMINATE_ORDER_BY_KEY.type()));
                            Assertions.assertFalse(mask.get(RuleType.PUSH_DOWN_JOIN_OTHER_CONDITION.type()));
                            Assertions.assertFalse(mask.get(RuleType.PUSH_DOWN_FILTER_THROUGH_WINDOW.type()));
                            Assertions.assertFalse(mask.get(RuleType.PUSH_FILTER_INTO_SCHEMA_SCAN.type()));
                            Assertions.assertFalse(mask.get(RuleType.ELIMINATE_OUTER_JOIN.type()));
                            Assertions.assertFalse(mask.get(RuleType.INFER_FILTER_NOT_NULL.type()));
                            Assertions.assertFalse(mask.get(RuleType.INFER_JOIN_NOT_NULL.type()));
                            Assertions.assertFalse(mask.get(RuleType.ELIMINATE_NOT_NULL.type()));
                            Assertions.assertFalse(mask.get(RuleType.INFER_PREDICATES.type()));
                            Assertions.assertFalse(mask.get(
                                    RuleType.EXTRACT_SINGLE_TABLE_EXPRESSION_FROM_DISJUNCTION.type()));
                            Assertions.assertFalse(mask.get(RuleType.BINDING_RELATION.type()));
                            Assertions.assertEquals("+02:00", session.getTimeZone());
                            return Mockito.mock(PhysicalPlan.class);
                        }))) {
            LogicalPlan plan = (LogicalPlan) SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(sql, 0L);
            SPMOptimizer.optimize(ctx, plan, sql);
            Assertions.assertEquals(1, mocked.constructed().size());
            Assertions.assertFalse(session.enableCTEMaterialize);
            Assertions.assertEquals(7, session.inlineCTEReferencedThreshold);
            Assertions.assertEquals(0, session.cteInlineMode);
            Assertions.assertEquals(1, SessionVariable.getTopNLazyMaterializationThreshold());
            Assertions.assertTrue(ctx.getOverriddenSessionVars().isEmpty());
        } finally {
            ConnectContext.remove();
        }
    }

    // ====================: the nested statement context is closed ====================

    @Test
    public void testReplayChecksBindingsBeforeRewriteInOnePass() {
        ConnectContext ctx = new ConnectContext();
        SessionVariable session = new SessionVariable();
        ctx.setSessionVariable(session);
        ctx.setThreadLocalInfo();
        String sql = "SELECT 1.0";
        StatementContext outer = new StatementContext(ctx, new OriginStatement(sql, 0));
        ctx.setStatementContext(outer);
        LogicalPlan plan = (LogicalPlan) new NereidsParser().parseSingle(sql);
        LogicalPlan analyzed = Mockito.mock(LogicalPlan.class);
        DecimalV3Type type = DecimalV3Type.createDecimalV3Type(38, 10);
        Mockito.when(analyzed.getOutput()).thenReturn(List.of(new SlotReference("v", type)));
        CascadesContext cascades = Mockito.mock(CascadesContext.class);
        Mockito.when(cascades.getRewritePlan()).thenReturn(analyzed);
        try (MockedConstruction<NereidsPlanner> planners = Mockito.mockConstruction(
                NereidsPlanner.class, (planner, construction) -> {
                    Mockito.when(planner.getCascadesContext()).thenReturn(cascades);
                    Mockito.when(planner.planWithLock(Mockito.any(), Mockito.any(), Mockito.any()))
                            .thenAnswer(invocation -> {
                                Assertions.assertEquals(ExplainLevel.NONE, invocation.getArgument(2));
                                ctx.getStatementContext().getPlannerHooks().forEach(hook -> hook.afterAnalyze(planner));
                                if (construction.getCount() > 2) {
                                    Assertions.fail("Mismatched replay must stop before Rewrite");
                                }
                                return Mockito.mock(PhysicalPlan.class);
                            });
                })) {
            SPMOptimizer.BindAnalysis bind = SPMOptimizer.validateReplayPlan(
                    ctx, plan, sql, new SessionVariable(), null);
            Assertions.assertEquals(List.of(type.toSql()), bind.outputTypes());
            Assertions.assertEquals(SPMAliasCalls.Contract.EMPTY, bind.aliasContract());
            Assertions.assertEquals(bind, SPMOptimizer.validateReplayPlan(ctx, plan, sql, new SessionVariable(), bind));
            SPMOptimizer.BindAnalysis wrongType = new SPMOptimizer.BindAnalysis(List.of("INT"), bind.aliasContract());
            SPMOptimizer.BindAnalysis wrongAlias = new SPMOptimizer.BindAnalysis(bind.outputTypes(), null);
            for (SPMOptimizer.BindAnalysis mismatch : List.of(wrongType, wrongAlias)) {
                Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                        () -> SPMOptimizer.validateReplayPlan(ctx, plan, sql, new SessionVariable(), mismatch));
                Assertions.assertSame(outer, ctx.getStatementContext());
                Assertions.assertSame(session, ctx.getSessionVariable());
            }
            Assertions.assertEquals(4, planners.constructed().size());
            for (NereidsPlanner planner : planners.constructed()) {
                Mockito.verify(planner).planWithLock(Mockito.same(plan), Mockito.any(), Mockito.eq(ExplainLevel.NONE));
            }
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testCaptureFlagRestoresOuterStateOnNestedSuccessAndFailure() throws Exception {
        ConnectContext ctx = new ConnectContext();
        ctx.setSessionVariable(new SessionVariable());
        ctx.setThreadLocalInfo();
        StatementContext outer = new StatementContext(ctx, new OriginStatement("SELECT 1", 0));
        ctx.setStatementContext(outer);
        ctx.addOverriddenSessionVars(Set.of(SessionVariable.QUERY_TIMEOUT));
        Set<String> outerOverrides = ctx.getOverriddenSessionVars();
        LogicalPlan plan = (LogicalPlan) new NereidsParser().parseSingle("SELECT 1");
        try (MockedConstruction<NereidsPlanner> mocked = Mockito.mockConstruction(
                NereidsPlanner.class, (planner, construction) -> Mockito
                        .when(planner.planWithLock(Mockito.any(), Mockito.any(), Mockito.any()))
                        .thenAnswer(invocation -> {
                            Assertions.assertTrue(SPMOptimizer.isCaptureInProgress());
                            Assertions.assertFalse(ctx.isSessionVarOverridden(SessionVariable.ENABLE_CTE_MATERIALIZE));
                            Assertions.assertTrue(ctx.isSessionVarOverridden(SessionVariable.QUERY_TIMEOUT));
                            if (construction.getCount() == 1) {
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
                                Set<String> captureOverrides = ctx.getOverriddenSessionVars();
                                SPMOptimizer.optimize(ctx, plan, "SELECT 1");
                                Assertions.assertEquals(captureOverrides, ctx.getOverriddenSessionVars());
                                Assertions.assertTrue(SPMOptimizer.isCaptureInProgress(),
                                        "nested success must preserve the outer capture");
                                IllegalStateException failure = Assertions.assertThrows(IllegalStateException.class,
                                        () -> SPMOptimizer.optimize(ctx, plan, "SELECT 1"));
                                Assertions.assertEquals("inner capture failed", failure.getMessage());
                                Assertions.assertEquals(captureOverrides, ctx.getOverriddenSessionVars());
                                Assertions.assertTrue(SPMOptimizer.isCaptureInProgress(),
                                        "nested failure must preserve the outer capture");
                            } else if (construction.getCount() == 2) {
                                BitSet disabled = new BitSet();
                                Assertions.assertNotSame(disabled, SPMOptimizer.freezeExpressionRuleMask(disabled));
                            } else if (construction.getCount() == 3) {
                                throw new IllegalStateException("inner capture failed");
                            }
                            return Mockito.mock(PhysicalPlan.class);
                        }))) {
            Assertions.assertFalse(SPMOptimizer.isCaptureInProgress());
            SPMOptimizer.optimize(ctx, plan, "SELECT 1");
            Assertions.assertEquals(3, mocked.constructed().size());
            Assertions.assertEquals(outerOverrides, ctx.getOverriddenSessionVars());
            Assertions.assertSame(outer, ctx.getStatementContext());
            Assertions.assertFalse(SPMOptimizer.isCaptureInProgress());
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
        Cast coercion = new Cast(source, DoubleType.INSTANCE).withSpmImplicitCoercion();
        Assertions.assertNotEquals(new Cast(source, DoubleType.INSTANCE), coercion);
        Assertions.assertTrue(coercion.withChildren(List.of(source)).isSpmImplicitCoercion());
        Assertions.assertTrue(coercion.withTargetType(sourceType).isSpmImplicitCoercion());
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
