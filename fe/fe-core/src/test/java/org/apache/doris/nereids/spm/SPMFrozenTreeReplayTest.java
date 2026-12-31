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

import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.spm.manager.BaselineManagerTestAccess;
import org.apache.doris.nereids.spm.matcher.SPMFrozenTreeReplacer;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAssertNumRows;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.statistics.repository.ResultRow;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

/**
 * M3 milestone test: rewrite replays the FROZEN optimal plan (SR-aligned).
 *
 * After CREATE BASELINE (buildBaselineFromSql) the baseline's planSql is the frozen
 * optimal plan - decompiled from the SPM-optimized physical plan and carrying the
 * placeholder ids (_spm_const_var(id) / _spm_const_list(id)), the join
 * distribution hints ([BROADCAST] / [SHUFFLE]) and the pushed-down structure. On a
 * rewrite hit SPMPlanner re-parses that frozen text and substitutes the user values by
 * placeholder id (SPMFrozenTreeReplacer), so the rewritten tree starts from the
 * frozen optimal structure instead of the user's raw SQL structure.
 *
 * These tests hand-build a BaselinePlan with a frozen (placeholder-carrying) planSql -
 * the equivalent of what buildBaselineFromSql stores after a successful decompile - and
 * verify the rewrite path: scalar / CAST-wrapped placeholders, IN-list placeholders,
 * join distribution hint preservation, and the rejection of plan-only placeholders.
 */
public class SPMFrozenTreeReplayTest extends SPMReplayTestBase {

    // ==================== frozen-tree rewrite (re-parse + id substitution) ====================

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT /*+ SET_VAR(query_timeout=100) */ k FROM t WHERE k>1",
            "WITH x AS (SELECT /*+ SET_VAR(query_timeout=100) */ k FROM t WHERE k>1) SELECT k FROM x",
            "SELECT k, (SELECT /*+ SET_VAR(query_timeout=100) */ MAX(k) FROM t) AS m FROM t"
    })
    public void testFrozenSqlOmitsSetVar(String sql) throws Exception {
        SessionVariable original = connectContext.getSessionVariable();
        try {
            connectContext.setSessionVariable(VariableMgr.cloneSessionVariable(original));
            String frozen = capture(sql).getPlanSql();
            LogicalPlan parsed = SPMPlanTreeSupport.parseFrozenSqlWithoutSetVarSideEffects(frozen);
            SPMPlanTreeSupport.walkPlans(parsed, node -> {
                if (node instanceof LogicalSelectHint) {
                    Assertions.assertFalse(((LogicalSelectHint<?>) node).getHints().stream()
                            .anyMatch(SelectHintSetVar.class::isInstance), frozen);
                }
            });
        } finally {
            connectContext.setSessionVariable(original);
        }
    }

    /**
     * A scalar placeholder wrapped by the optimizer's CAST survives the replay: the
     * frozen text a > CAST(_spm_const_var(1) AS INT) is re-parsed, the placeholder
     * is replaced with the user value inside the CAST and no placeholder call remains.
     */
    @Test
    public void testFrozenScalarCastRewrite() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT * FROM t1 WHERE a > 100";
        // frozen planSql as produced by the decompiler (id-only placeholder, CAST kept)
        String frozenPlanSql =
                "SELECT * FROM t1 WHERE (a > CAST(_spm_const_var(1) AS INT))";
        manager.createBaseline(frozenBaseline(bindSql, frozenPlanSql));

        LogicalPlan userPlan = parse("SELECT * FROM t1 WHERE a > 42");
        long deadline = System.currentTimeMillis() + 5000;
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan, deadline);

        Assertions.assertNotNull(rewritten,
                "structurally identical user query must hit the frozen-text baseline");
        Assertions.assertTrue(planner.getUsedBaselineId() > 0, "used baseline id must be set");
        String exprSqls = allExprSqls(rewritten);
        // the user value is substituted inside the preserved CAST wrapper
        Assertions.assertTrue(exprSqls.toUpperCase(java.util.Locale.ROOT).contains("CAST(42 AS INT)"),
                "user value must be substituted into the frozen tree: " + exprSqls);
        Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(rewritten),
                "no placeholder call may remain in the rewritten tree");
        Assertions.assertFalse(exprSqls.contains("_spm_const_var"),
                "no placeholder may appear in the rewritten SQL: " + exprSqls);
    }

    /**
     * The frozen JOIN plan keeps its join distribution hint ([BROADCAST]) and its
     * subquery-nesting structure after the replay: the rewritten tree must carry the
     * hint so the later full optimization starts from the frozen join structure.
     */
    @Test
    public void testFrozenJoinHintPreserved() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT * FROM t1 JOIN t2 ON t1.a = t2.x WHERE t1.a > 100";
        // frozen planSql: filter pushed into a nested subquery + [BROADCAST] join hint
        String frozenPlanSql = "SELECT * FROM (SELECT * FROM t1 "
                + "WHERE (a > CAST(_spm_const_var(1) AS INT))) t_5 "
                + "INNER JOIN [BROADCAST] t2 ON (t_5.a = t2.x)";
        manager.createBaseline(frozenBaseline(bindSql, frozenPlanSql));

        LogicalPlan userPlan = parse("SELECT * FROM t1 JOIN t2 ON t1.a = t2.x WHERE t1.a > 42");
        long deadline = System.currentTimeMillis() + 5000;
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan, deadline);

        Assertions.assertNotNull(rewritten, "frozen JOIN plan must be replayed on a hit");
        String tree = rewritten.treeString();
        Assertions.assertTrue(tree.contains("hint=[broadcast]"),
                "frozen join distribution hint must be preserved in the replay: " + tree);
        Assertions.assertTrue(allExprSqls(rewritten).contains("42"),
                "user value must be substituted: " + allExprSqls(rewritten));
        Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(rewritten),
                "no placeholder call may remain: " + tree);
    }

    /**
     * An IN-list placeholder of the frozen text is replaced with the user's actual IN
     * list. The synthetic body wraps the typed list marker in a CAST,
     * so the replacer must detect the list call THROUGH the CAST.
     */
    @Test
    public void testFrozenInListRewrite() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT * FROM t1 WHERE b IN (1, 2, 3)";
        String frozenPlanSql =
                "SELECT * FROM t1 WHERE (b IN (CAST(_spm_const_list(1, 'INT') AS INT)))";
        manager.createBaseline(frozenBaseline(bindSql, frozenPlanSql));

        LogicalPlan userPlan = parse("SELECT * FROM t1 WHERE b IN (10, 20)");
        long deadline = System.currentTimeMillis() + 5000;
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan, deadline);

        Assertions.assertNotNull(rewritten, "IN-list query must be rewritten from the frozen text");
        String exprSqls = allExprSqls(rewritten);
        Assertions.assertTrue(exprSqls.contains("10"), "user IN value 10 missing: " + exprSqls);
        Assertions.assertTrue(exprSqls.contains("20"), "user IN value 20 missing: " + exprSqls);
        Assertions.assertFalse(exprSqls.contains("_spm_const_list"),
                "no list placeholder may remain: " + exprSqls);
        Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(rewritten),
                "no placeholder call may remain in the rewritten tree: " + exprSqls);
    }

    /**
     * A frozen placeholder with no user-extracted value (a plan-only placeholder) must
     * never reach the analyzer: the rewrite is rejected (falls back and returns null when
     * no other rewrite source exists).
     */
    @Test
    public void testFrozenPlanOnlyPlaceholderRejected() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT * FROM t1 WHERE a > 100";
        // frozen text carries an extra placeholder (id 2) with no bind-side counterpart
        String frozenPlanSql = "SELECT * FROM t1 WHERE (a > CAST(_spm_const_var(1) AS INT)) "
                + "AND (b < CAST(_spm_const_var(2) AS INT))";
        assertReplayControl(bindSql, "SELECT * FROM t1 WHERE (a > CAST(_spm_const_var(1) AS INT))",
                "SELECT * FROM t1 WHERE a > 42");
        manager.createBaseline(frozenBaseline(bindSql, frozenPlanSql));

        LogicalPlan userPlan = parse("SELECT * FROM t1 WHERE a > 42");
        long deadline = System.currentTimeMillis() + 5000;
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan, deadline);

        Assertions.assertNull(rewritten,
                "a frozen plan-only placeholder (no user value) must reject the rewrite");
    }

    /**
     * The caller-label realignment must not descend PAST the node that
     * produces the caller's rows. An aggregate-rooted query (GROUP BY without a
     * projection above the aggregate) has no root project, so the walk used to cross the
     * aggregate and land on the INNER derived-table project, renaming its items position
     * by position. The decompiler renders the frozen plan's own item order (here
     * (b, substring(..) AS cc)), which can differ from the caller's own text order (here
     * (cc, b)); the positional rename then SWAPPED the derived column names and the outer
     * references (GROUP BY cc, sum(b)) bound to the wrong side - the real TPCH q22 replay
     * grouped by c_acctbal and summed the country code. The walk must stop at the
     * aggregate (its outputs ARE the caller-visible list) and leave the inner block alone.
     */
    @Test
    public void testAggregateRootAlignKeepsInnerDerivedLabels() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT cc, count(*) AS n, sum(b) AS s "
                + "FROM (SELECT substr(p, 1, 2) AS cc, b FROM t1) t GROUP BY cc";
        // frozen text as the decompiler renders an aggregate-rooted query: the derived
        // projection is reordered (the computed column last) and the aggregate carries
        // the output list itself
        String frozenPlanSql = "SELECT cc, count(*) AS n, sum(b) AS s "
                + "FROM (SELECT b, substring(p, _spm_const_var(1), _spm_const_var(2)) AS cc "
                + "FROM t1) t GROUP BY cc";
        manager.createBaseline(frozenBaseline(bindSql, frozenPlanSql));

        LogicalPlan userPlan = parse(bindSql);
        long deadline = System.currentTimeMillis() + 5000;
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan, deadline);

        Assertions.assertNotNull(rewritten, "the aggregate-rooted baseline must replay");
        Assertions.assertTrue(planner.getUsedBaselineId() > 0, "used baseline id must be set");
        LogicalProject<?> derivedProject = findDerivedProject(rewritten);
        Assertions.assertNotNull(derivedProject,
                "the frozen replay must keep its derived projection: " + rewritten.treeString());
        Assertions.assertEquals(2, derivedProject.getProjects().size(),
                "the derived projection must keep both items: " + rewritten.treeString());
        // the inner query block's labels are NOT caller-visible output labels: the
        // alignment must leave them exactly as the frozen text spelled them
        Assertions.assertEquals("b", derivedProject.getProjects().get(0).getName(),
                "the derived item order must not be renamed: " + rewritten.treeString());
        Expression computed = derivedProject.getProjects().get(1);
        Assertions.assertTrue(computed instanceof UnboundAlias,
                "the computed column must stay an explicit alias: " + rewritten.treeString());
        Assertions.assertEquals("cc", ((UnboundAlias) computed).getAlias().orElse(null),
                "the computed derived column must keep its own label: "
                        + rewritten.treeString());
    }

    /**
     * Equal OUTER limits do not make a manual plan equivalent - its INNER cap
     * can truncate a DIFFERENT slice before the caller's own sort (ORDER BY ASC LIMIT 2
     * inside, then a descending outer sort). The candidate must be skipped although both
     * trees ask for LIMIT 2.
     */
    @Test
    public void testInnerCapOfAManualPlanIsCheckedForEqualOuterLimits() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT k FROM internal.spm_replay.t1 WHERE k > 5 ORDER BY k DESC LIMIT 2";
        String frozenPlanSql = "SELECT k FROM (SELECT k FROM internal.spm_replay.t1 WHERE k > "
                + "_spm_const_var(1) ORDER BY k ASC LIMIT 2) t_0 ORDER BY k DESC LIMIT 2";
        assertReplayControl(bindSql,
                "SELECT k FROM internal.spm_replay.t1 WHERE k > _spm_const_var(1) ORDER BY k DESC LIMIT 2",
                bindSql);
        manager.createBaseline(frozenBaseline(bindSql, frozenPlanSql));

        LogicalPlan userPlan = parse(bindSql);
        long deadline = System.currentTimeMillis() + 5000;
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan, deadline);

        Assertions.assertNull(rewritten, "the manual plan's inner cap picks a different"
                + " slice than the caller's own plan; the candidate must be skipped");
    }

    /**
     * Control for: a frozen plan whose caps are exactly the caller's own (a
     * single top-level TopN) keeps hitting.
     */
    @Test
    public void testFrozenPlanWithOnlyTheCallersOwnCapStillHits() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT k FROM internal.spm_replay.t1 WHERE k > 5 ORDER BY k DESC LIMIT 2";
        String frozenPlanSql = "SELECT k FROM internal.spm_replay.t1 WHERE k > CAST(_spm_const_var(1) AS INT)"
                + " ORDER BY k DESC LIMIT 2";
        manager.createBaseline(frozenBaseline(bindSql, frozenPlanSql));

        LogicalPlan userPlan = parse(bindSql);
        long deadline = System.currentTimeMillis() + 5000;
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan, deadline);

        Assertions.assertNotNull(rewritten,
                "a frozen plan carrying exactly the caller's own cap must keep hitting");
    }

    /**
     * Matching the CAPTURED limit VALUE is not a contract. A manual plan
     * 'SELECT k FROM internal.spm_replay.t1' freezes a text with NO limit node at all - mergeLimits
     * only replaces the VALUE of a cap that aligns positionally, it cannot ADD a missing
     * one - so a LIMIT 2 caller used to be answered with EVERY row. The candidate must be
     * skipped unless the replayed tree actually carries the caller's cap.
     */
    @Test
    public void testReplayWithoutTheCallersCapIsRejected() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT k FROM internal.spm_replay.t1 ORDER BY k LIMIT 2";
        // the frozen manual plan has no cap the merge could align with
        String frozenPlanSql = "SELECT k FROM internal.spm_replay.t1 ORDER BY k";
        assertReplayControl(bindSql, bindSql, bindSql);
        manager.createBaseline(frozenBaseline(bindSql, frozenPlanSql));

        LogicalPlan userPlan = parse(bindSql);
        long deadline = System.currentTimeMillis() + 5000;
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan, deadline);

        Assertions.assertNull(rewritten,
                "a replay that cannot CARRY the caller's LIMIT must be skipped");
        Assertions.assertTrue(planner.getUsedBaselineId() <= 0,
                "no baseline may be reported as hit: " + planner.getUsedBaselineId());
    }

    /**
     * The CALLER's own nested caps must survive the replay as well. A manual
     * plan that kept only the OUTER cap passed the one-directional containment
     * (replayed caps ⊆ caller caps) although the replayed tree answers with the outer
     * cap ALONE: the caller's INNER cap used to truncate a different slice first, so the
     * two plans return different rows.
     */
    @Test
    public void testCallerInnerCapMustSurviveTheReplay() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT k FROM (SELECT k FROM internal.spm_replay.t1 ORDER BY k LIMIT 1) s"
                + " ORDER BY k LIMIT 2";
        String frozenPlanSql = "SELECT k FROM internal.spm_replay.t1 ORDER BY k LIMIT 2";
        assertReplayControl(bindSql, bindSql, bindSql);
        manager.createBaseline(frozenBaseline(bindSql, frozenPlanSql));

        LogicalPlan userPlan = parse(bindSql);
        long deadline = System.currentTimeMillis() + 5000;
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan, deadline);

        Assertions.assertNull(rewritten,
                "the replay lacks the caller's INNER cap: it returns more rows than the"
                        + " caller's own plan, so the candidate must be skipped");
        Assertions.assertTrue(planner.getUsedBaselineId() <= 0,
                "no baseline may be reported as hit: " + planner.getUsedBaselineId());
    }

    @Test
    public void testRootLimitAllowsAdditionalTieBreakers() throws Exception {
        String bind = "SELECT k, a FROM internal.spm_replay.t1 ORDER BY k DESC LIMIT 1";
        String replay = bind.replace("k DESC", "k DESC, a");
        assertReplayControl(bind, replay, bind);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT %sk FROM t WHERE k>1 ORDER BY k",
            "WITH a AS (SELECT %sk FROM t WHERE k>1) SELECT k FROM a ORDER BY k",
            "SELECT (SELECT %sMAX(k) FROM t) AS v",
            "SELECT k FROM t WHERE EXISTS (SELECT %sk FROM t WHERE k>1) ORDER BY k",
            "SELECT k FROM t WHERE k IN (SELECT %sk FROM t WHERE k>1) ORDER BY k"
    })
    public void testMvHintsRejectCreationAndBypassReplay(String template) throws Exception {
        String plain = String.format(template, "");
        long id = manager.createBaseline(capture(plain));
        assertHit(plain, id);
        for (String hint : List.of("USE_MV(mv1)", "no_use_mv(mv1)")) {
            String hinted = String.format(template, "/*+ " + hint + " */ ");
            assertMiss(hinted);
            assertMvHintRejected(hinted, hinted);
            assertMvHintRejected(hinted, plain);
            assertMvHintRejected(plain, hinted);
        }
        assertHit(plain, id);
    }

    private void assertMvHintRejected(String bind, String plan) {
        createStatementCtx(bind);
        UserException error = Assertions.assertThrows(UserException.class,
                () -> new SPMPlanner().buildBaselineFromSql(connectContext, bind, plan, false));
        Assertions.assertTrue(error.getMessage().contains("SPM does not support USE_MV or NO_USE_MV"),
                error.getMessage());
    }

    @Test
    public void testMvHintBypassesReplayAndIgnoresHintText() throws Exception {
        String suffix = " k FROM t ORDER BY k";
        String plain = "SELECT /* NO_USE_MV(mv1) */" + suffix;
        createStatementCtx(plain);
        long id = manager.createBaseline(capture(plain));
        assertHit(plain, id);
        assertMiss("SELECT /*+ SET_VAR(query_timeout=100) USE_MV(mv1) */" + suffix);
        assertMiss("SELECT /*+ NO_USE_MV(mv1) */" + suffix);
        assertHit(plain, id);
        String literal = "SELECT 'USE_MV(mv1)' AS v";
        assertHit(literal, manager.createBaseline(capture(literal)));
    }

    @ParameterizedTest
    @CsvSource({
            "t, spm_replay.t",
            "t, internal.spm_replay.t",
            "spm_replay.t, t",
            "spm_replay.t, internal.spm_replay.t",
            "internal.spm_replay.t, t",
            "internal.spm_replay.t, spm_replay.t"
    })
    public void testManualPlanAcceptsEquivalentTableNames(String bindTable, String planTable) throws Exception {
        String suffix = " WHERE k > 0 ORDER BY k LIMIT 2";
        String bind = "SELECT k FROM " + bindTable + suffix;
        String plan = "SELECT /*+ ORDERED */ k FROM " + planTable + suffix;
        createStatementCtx(bind);
        BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, bind, plan, false);
        Assertions.assertEquals(Boolean.TRUE, baseline.getPlanSql().startsWith("/* SPM_FREEZE_V1 */"));
        Assertions.assertEquals(bind, baseline.getBindSql());
        String digest = parse("SELECT k FROM internal.spm_replay.t" + suffix).toSpmDigest();
        Assertions.assertEquals(digest, baseline.getBindSqlDigest());
        Assertions.assertEquals(digest, baseline.getPlanSqlDigest());
        long id = manager.createBaseline(baseline);
        assertHit("SELECT k FROM t WHERE k > 1 ORDER BY k LIMIT 3", id);
        assertHit("SELECT k FROM internal.spm_replay.t WHERE k > 1 ORDER BY k LIMIT 1 OFFSET 1", id);
        assertMiss("SELECT k FROM internal.other_db.t WHERE k > 1 ORDER BY k LIMIT 3");
    }

    @ParameterizedTest
    @ValueSource(strings = {"internal.other_db.t", "other_catalog.spm_replay.t"})
    public void testManualPlanRejectsOtherNamespace(String otherTable) {
        String bind = "SELECT k FROM t";
        createStatementCtx(bind);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> new SPMPlanner().buildBaselineFromSql(connectContext, bind, "SELECT k FROM " + otherTable, false));
        Assertions.assertTrue(error.getMessage().contains("SPM cannot align"), error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT k FROM t UNION ALL SELECT k FROM u",
            "SELECT k FROM t UNION SELECT k FROM u",
            "SELECT k FROM t UNION ALL SELECT k FROM u ORDER BY k",
            "SELECT a.k FROM t a CROSS JOIN u b",
            "SELECT a.k FROM t a LEFT JOIN u b ON a.k=b.k",
            "SELECT DISTINCT a.k FROM t a CROSS JOIN u b",
            "SELECT DISTINCT a.k FROM t a LEFT JOIN u b ON a.k=b.k",
            "SELECT a.k FROM t a CROSS JOIN u b ORDER BY a.k"
    })
    public void testDeriveBranchLimitsOnlyOnReplay(String query) throws Exception {
        String bind = query + " LIMIT 2";
        BaselinePlan baseline = capture(bind);
        LogicalPlan frozen = parse(baseline.getPlanSql());
        Assertions.assertTrue(SPMPlanTreeSupport.onlyTopCap(new SPMPlanTreeSupport.ReplayContracts(frozen)),
                baseline.getPlanSql());
        long id = manager.createBaseline(baseline);
        assertHit(bind, id);
        assertHit(query + " LIMIT 3", id);
        assertHit(query + " LIMIT 1 OFFSET 2", id);
        assertHit(query + " LIMIT 0", id);
    }

    @Test
    public void testExplicitBranchLimitSurvivesOuterPagination() throws Exception {
        String branch = "(SELECT k FROM t LIMIT 2) UNION ALL SELECT k FROM u";
        String bind = branch + " LIMIT 2";
        BaselinePlan baseline = capture(bind);
        LogicalPlan expected = SPMPlanTreeSupport.namespaceQualified(parse(bind), "internal", "spm_replay");
        Assertions.assertTrue(SPMPlanTreeSupport.rowLimitsEquivalentModuloOccurrence(
                new SPMPlanTreeSupport.ReplayContracts(parse(baseline.getPlanSql())),
                new SPMPlanTreeSupport.ReplayContracts(expected)), baseline.getPlanSql());
        long id = manager.createBaseline(baseline);
        assertHit(branch + " LIMIT 3", id);
        assertHit(branch + " LIMIT 1 OFFSET 2", id);
        assertMiss(bind.replace("LIMIT 2)", "LIMIT 1)"));
    }

    @Test
    public void testRejectUnrequestedBranchLimitEvenWithUnchangedTopLimit() throws Exception {
        String bind = "SELECT k FROM internal.spm_replay.t UNION ALL SELECT k FROM internal.spm_replay.u LIMIT 2";
        assertReplayControl(bind, bind, bind);
        String extra = "(SELECT k FROM internal.spm_replay.t LIMIT 2) UNION ALL "
                + "SELECT k FROM internal.spm_replay.u LIMIT 2";
        manager.createBaseline(frozenBaseline(bind, extra));
        assertMiss(bind);
    }

    @Test
    public void testNestedLimitPromotedToRoot() throws Exception {
        String bind = "SELECT k FROM (SELECT k FROM t WHERE k < 4 ORDER BY k DESC LIMIT 1) s";
        BaselinePlan baseline = capture(bind);
        Assertions.assertNull(SPMPlanTreeSupport.topLevelLimitOf(parse(bind)));
        Assertions.assertArrayEquals(new long[] {1, 0},
                SPMPlanTreeSupport.topLevelLimitOf(parse(baseline.getPlanSql())), baseline.getPlanSql());

        long id = manager.createBaseline(baseline);
        assertHit(bind, id);
        assertHit(bind.replace("k < 4", "k < 3"), id);
        assertMiss(bind.replace("LIMIT 1", "LIMIT 2"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"k ASC NULLS LAST", "k DESC NULLS FIRST", "k DESC NULLS LAST, a"})
    public void testNestedLimitRejectsDifferentOrder(String changedOrder) throws Exception {
        String bind = "SELECT k FROM (SELECT k, a FROM t1 ORDER BY k DESC NULLS LAST LIMIT 1) s";
        String changed = bind.replace("k DESC NULLS LAST", changedOrder);
        createStatementCtx(bind);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> new SPMPlanner().buildBaselineFromSql(connectContext, bind, changed, false));
        Assertions.assertTrue(error.getMessage().contains("the order keys differ"), error.getMessage());

        long id = manager.createBaseline(capture(bind));
        assertHit(bind, id);
        assertMiss(changed);
    }

    private void assertMiss(String sql) {
        SPMPlanner planner = new SPMPlanner();
        Assertions.assertNull(planner.tryRewritePlan(parse(sql), System.currentTimeMillis() + 5000), sql);
        Assertions.assertTrue(planner.getUsedBaselineId() <= 0, sql);
    }

    /**
     * A real global UDF named like the marker whose FIRST argument is not the
     * marker id must still have its OTHER arguments substituted. The old early return left
     * a genuine nested marker in the tree, and the residue scan then rejected a persisted
     * frozen baseline that has no parameterized-tree fallback.
     */
    @Test
    public void testMarkerNamedFunctionStillHasItsArgumentsSubstituted() throws Exception {
        // the explicit alias keeps the DERIVED label (which carries the original text
        // verbatim as a plain name) out of the collected expression SQL
        LogicalPlan parsed = parse("SELECT _spm_const_var(a, _spm_const_var(1)) AS f FROM t1");
        java.util.Map<Long, Expression> values = new java.util.HashMap<>();
        values.put(1L, new org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral(42));
        SPMFrozenTreeReplacer replacer = new SPMFrozenTreeReplacer();
        LogicalPlan rewritten = SPMPlanTreeSupport.transform(parsed,
                expr -> expr.accept(replacer, values));
        String sql = allExprSqls(rewritten);
        Assertions.assertTrue(sql.contains("42"),
                "the nested marker must be substituted: " + sql);
        Assertions.assertFalse(sql.contains("_spm_const_var(1)"),
                "no marker may remain: " + sql);
        // the UnboundSlot first argument renders quoted ('a): the real call stays an
        // unqualified UDF with a NON-numeric first argument, so it is not a marker
        Assertions.assertTrue(sql.contains("_spm_const_var('a"),
                "the real UDF call itself must stay: " + sql);
    }

    /** A literal-free frozen join has an empty substitution map and still pins distribution. */
    @Test
    public void testLiteralFreeFrozenJoinReplaysImmediately() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT * FROM t1 JOIN t2 ON t1.a = t2.x";
        // decompiled rendering of a literal-free hinted join: NO placeholder call
        String frozenPlanSql = "SELECT * FROM (SELECT * FROM t1) t_5 "
                + "INNER JOIN [BROADCAST] t2 ON (t_5.a = t2.x)";
        BaselinePlan baseline = frozenBaseline(bindSql, frozenPlanSql);
        manager.createBaseline(baseline);

        LogicalPlan userPlan = parse(bindSql);
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan,
                System.currentTimeMillis() + 5000);

        Assertions.assertNotNull(rewritten,
                "a marker-free FROZEN text must replay (the provenance is the decompile,"
                        + " not the placeholder presence)");
        Assertions.assertTrue(rewritten.treeString().contains("hint=[broadcast]"),
                "the frozen join distribution choice must survive: " + rewritten.treeString());
        Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(rewritten),
                "an empty substitution map is fine: no placeholder may remain");
    }

    @Test
    public void testFoldedCastCannotConsumeCallerMarker() throws Exception {
        String bind = "SELECT CAST('abc' AS INT) AS k FROM t1";
        String caller = "SELECT CAST('42' AS INT) AS k FROM t1";
        assertReplayControl(bind, "SELECT CAST(_spm_const_var(1) AS INT) AS k FROM t1", caller);
        manager.createBaseline(frozenBaseline(bind, "SELECT CAST(NULL AS INT) AS k FROM t1"));
        Assertions.assertNull(new SPMPlanner().tryRewritePlan(parse(caller), System.currentTimeMillis() + 5000));
    }

    @ParameterizedTest
    @CsvSource({
            "disable_nereids_rules, EXISTS_APPLY_TO_JOIN, SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k=t.k)",
            "disable_nereids_rules, IN_APPLY_TO_JOIN, SELECT k FROM t WHERE k IN (SELECT k FROM u)",
            "disable_nereids_rules, SCALAR_APPLY_TO_JOIN, SELECT k FROM t WHERE k > (SELECT min(k) FROM u)",
            "disable_nereids_expression_rules, LOG_TO_LN, SELECT log(k) AS v FROM t"
    })
    public void testDisabledCallerRuleCannotBeBypassed(String variable, String rule, String query) throws Exception {
        long id = manager.createBaseline(capture(query));
        assertHit(query, id);
        SessionVariable original = connectContext.getSessionVariable();
        try {
            SessionVariable session = VariableMgr.cloneSessionVariable(original);
            connectContext.setSessionVariable(session);
            VariableMgr.setVar(session, new SetVar(variable, new StringLiteral(rule)));
            assertMiss(query);
        } finally {
            connectContext.setSessionVariable(original);
        }
        assertHit(query, id);
    }

    @ParameterizedTest
    @ValueSource(strings = {SessionVariable.REQUIRED_GROUP_IDS, SessionVariable.NTH_OPTIMIZED_PLAN})
    public void testCallerPlanSelectionSkipsFrozenReplay(String variable) throws Exception {
        long id = manager.createBaseline(capture("SELECT k FROM t1 WHERE k=1"));
        String caller = "SELECT k FROM t1 WHERE k=2";
        assertHit(caller, id);
        SessionVariable original = connectContext.getSessionVariable();
        try {
            SessionVariable session = VariableMgr.cloneSessionVariable(original);
            connectContext.setSessionVariable(session);
            VariableMgr.setVar(session, new SetVar(variable, new StringLiteral("2")));
            assertMiss(caller);
        } finally {
            connectContext.setSessionVariable(original);
        }
        assertHit(caller, id);
    }

    @Test
    public void testStrictCallerSkipsEvenRetainedConcreteCast() throws Exception {
        String bind = "SELECT * REPLACE(CAST('abc' AS INT) AS k) FROM t1";
        BaselinePlan row = capture(bind);
        Assertions.assertTrue(row.getPlanSql().contains("CAST(_spm_const_var("), row.getPlanSql());
        long id = manager.createBaseline(row);
        assertHit(bind, id);
        String strictHint = bind.replace("SELECT ", "SELECT /*+ SET_VAR(enable_strict_cast=true) */ ");
        Assertions.assertNull(new SPMPlanner().tryRewritePlan(parse(strictHint), System.currentTimeMillis() + 5000));
        connectContext.getSessionVariable().enableStrictCast = true;
        SPMPlanner strict = new SPMPlanner();
        Assertions.assertNull(strict.tryRewritePlan(parse(bind), System.currentTimeMillis() + 5000));
        Assertions.assertEquals(-1, strict.getUsedBaselineId());
    }

    /** Rebuild only BIND and replay the persisted join distribution. */
    @Test
    public void testLiteralFreeFrozenSurvivesReloadReplay() throws Exception {
        String bindSql = "SELECT * FROM t1 JOIN t2 ON t1.a = t2.x";
        String frozenPlanSql = "SELECT * FROM (SELECT * FROM t1) t_5 "
                + "INNER JOIN [BROADCAST] t2 ON (t_5.a = t2.x)";
        BaselinePlan captured = frozenBaseline(bindSql, frozenPlanSql);
        String digest = captured.getBindSqlDigest();
        long hash = captured.getBindSqlHash();

        ResultRow row = new ResultRow(List.of(
                "77", bindSql, digest, String.valueOf(hash), captured.getPlanSql(), "", "1.0",
                "-1", "USER", "ENABLED", "1767225600000000", "1767225600000000",
                String.valueOf(SqlModeHelper.currentMode()),
                "", captured.getPlanSqlDigest()));
        BaselinePlan rebuilt = BaselineManagerTestAccess.parsePersistedRow(row);
        Assertions.assertNotNull(rebuilt.getParameterizedBindPlan());
        manager.createBaseline(rebuilt);

        SPMPlanner planner = new SPMPlanner();
        LogicalPlan rewritten = planner.tryRewritePlan(parse(bindSql),
                System.currentTimeMillis() + 5000);
        Assertions.assertNotNull(rewritten, "the reloaded marker-free frozen row must replay");
        Assertions.assertTrue(rewritten.treeString().contains("hint=[broadcast]"),
                "the frozen join shape must survive the reload: " + rewritten.treeString());
    }

    @Test
    public void testMarkerShapeCannotReplaceTheFrozenContract() throws Exception {
        String bind = "SELECT * FROM t1 WHERE a > 100";
        BaselinePlan candidate = frozenBaseline(bind, "SELECT * FROM t1 WHERE a > _spm_const_var(1)");
        assertHit(bind, manager.createBaseline(candidate));
        manager.getAllBaselines().iterator().next().setPlanSql("SELECT * FROM t1 WHERE a > _spm_const_var(1)");
        assertMiss(bind);
    }

    /**
     * An ordinary fallback text whose literal merely CONTAINS a placeholder name must not
     * be replayed as frozen: the replacement substitutes nothing and the returned tree
     * would carry the CAPTURED literal values.
     */
    @Test
    public void testLiteralContainingPlaceholderNameIsNotReplayed() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT * FROM t1 WHERE a > 100";
        String ordinaryPlanSql = "SELECT * FROM t1 WHERE a > 100 AND 'x _spm_const_var(1) y' <> ''";
        assertReplayControl(bindSql, "SELECT * FROM t1 WHERE a > _spm_const_var(1)",
                "SELECT * FROM t1 WHERE a > 42");
        // Even a corrupt row carrying a valid header cannot consume the required ID from a string.
        manager.createBaseline(frozenBaseline(bindSql, ordinaryPlanSql));

        LogicalPlan userPlan = parse("SELECT * FROM t1 WHERE a > 42");
        long deadline = System.currentTimeMillis() + 5000;
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan, deadline);

        // no parameterized plan tree was stored on this hand-built baseline, so a
        // correctly rejected replay simply yields no rewrite (the captured 100 is never
        // returned as a "frozen" tree)
        Assertions.assertNull(rewritten,
                "an ordinary text containing a placeholder NAME in a literal must not be"
                        + " replayed as a frozen plan");
    }

    /**
     * A frozen placeholder inside a SUBQUERY plan (IN / EXISTS / scalar / residual
     * NOT IN - the LEFT NULL_AWARE ANTI JOIN case) must be substituted: the generic
     * visitor only walks Expression.children(), so without the explicit
     * visitSubqueryExpr the residue scan finds the call and rejects the replay.
     */
    @Test
    public void testFrozenSubqueryPlaceholdersAreSubstituted() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        assertFrozenSubqueryRewrite(planner,
                "SELECT * FROM t1 WHERE a IN (SELECT x FROM t2 WHERE y > 100)",
                "SELECT * FROM t1 WHERE a IN (SELECT x FROM t2 WHERE y > _spm_const_var(1))",
                "SELECT * FROM t1 WHERE a IN (SELECT x FROM t2 WHERE y > 42)");
        assertFrozenSubqueryRewrite(planner,
                "SELECT * FROM t1 WHERE EXISTS (SELECT x FROM t2 WHERE y > 100)",
                "SELECT * FROM t1 WHERE EXISTS (SELECT x FROM t2 WHERE y > _spm_const_var(1))",
                "SELECT * FROM t1 WHERE EXISTS (SELECT x FROM t2 WHERE y > 42)");
        assertFrozenSubqueryRewrite(planner,
                "SELECT * FROM t1 WHERE a > (SELECT max(y) FROM t2 WHERE z > 100)",
                "SELECT * FROM t1 WHERE a > (SELECT max(y) FROM t2 WHERE z > _spm_const_var(1))",
                "SELECT * FROM t1 WHERE a > (SELECT max(y) FROM t2 WHERE z > 42)");
        assertFrozenSubqueryRewrite(planner,
                "SELECT * FROM t1 WHERE a NOT IN (SELECT x FROM t2 WHERE y > 100)",
                "SELECT * FROM t1 WHERE a NOT IN (SELECT x FROM t2 WHERE y > _spm_const_var(1))",
                "SELECT * FROM t1 WHERE a NOT IN (SELECT x FROM t2 WHERE y > 42)");
    }

    /**
     * The ASSERT_ROWS relation of a frozen scalar-subquery plan replays: the user
     * value is substituted inside the assertion's subquery and the re-parsed tree
     * keeps the single-row contract (LogicalAssertNumRows) instead of leaking the
     * captured literal.
     */
    @Test
    public void testAssertRowsFrozenTextReplaysWithTheContract() throws Exception {
        SPMPlanner planner = new SPMPlanner();
        String bindSql = "SELECT * FROM t1 WHERE a > (SELECT y FROM t2 WHERE z > 100)";
        // the decompiler's rendering of the scalar-subquery unnest: the inner side
        // reaches the join as the ASSERT_ROWS relation
        String frozenPlanSql = "SELECT t1.* FROM t1 INNER JOIN"
                + " ASSERT_ROWS (SELECT y FROM t2 WHERE z > _spm_const_var(1)) t_0"
                + " ON (t1.a > t_0.y)";
        manager.createBaseline(frozenBaseline(bindSql, frozenPlanSql));

        LogicalPlan userPlan = parse(
                "SELECT * FROM t1 WHERE a > (SELECT y FROM t2 WHERE z > 42)");
        LogicalPlan rewritten = planner.tryRewritePlan(userPlan,
                System.currentTimeMillis() + 5000);

        Assertions.assertNotNull(rewritten,
                "a frozen ASSERT_ROWS baseline must replay: " + frozenPlanSql);
        boolean[] asserted = {false};
        SPMPlanTreeSupport.<RuntimeException>walkPlans(rewritten, plan -> {
            if (plan instanceof LogicalAssertNumRows) {
                asserted[0] = true;
            }
        });
        Assertions.assertTrue(asserted[0],
                "the replay must rebuild the single-row assertion: " + rewritten.treeString());
        Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(rewritten),
                "no placeholder call may remain anywhere in the replayed tree");
        Assertions.assertTrue(allExprSqlsDeep(rewritten).contains("42"),
                "the user value must be substituted inside the assert subquery: "
                        + allExprSqlsDeep(rewritten));
    }

    /** Asserts one frozen-subquery replay substitutes the user value everywhere. */
    private void assertFrozenSubqueryRewrite(SPMPlanner planner, String bindSql,
            String frozenPlanSql, String userSql) throws Exception {
        manager.createBaseline(frozenBaseline(bindSql, frozenPlanSql));
        long deadline = System.currentTimeMillis() + 5000;
        LogicalPlan rewritten = planner.tryRewritePlan(parse(userSql), deadline);
        Assertions.assertNotNull(rewritten,
                "a frozen placeholder inside a subquery plan must be substituted: "
                        + frozenPlanSql);
        Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(rewritten),
                "no placeholder call may remain anywhere in the rewritten tree");
        String exprSqls = allExprSqlsDeep(rewritten);
        Assertions.assertTrue(exprSqls.contains("42"),
                "the user value must be substituted into the subquery: " + exprSqls);
    }

    /**
     * The captured session mode is recorded on the baseline and drives the reload's
     * re-parse of the stored bindSql: under MODE_DEFAULT "a || b" rebuilds as a boolean
     * Or, so a CONCAT-mode baseline would silently stop matching after a restart.
     */
    @Test
    public void testAuditSqlModeDrivesBuildAndReload() throws Exception {
        long concatMode = SqlModeHelper.MODE_PIPES_AS_CONCAT;

        String sql = "SELECT a || b FROM t1";
        BaselinePlan baseline = SqlModeHelper.withSqlMode(concatMode, () -> {
            try {
                return SpmPlannerTestAccess.buildBaseline(new SPMPlanner(), sql, sql);
            } catch (UserException e) {
                throw new RuntimeException(e);
            }
        });
        Assertions.assertEquals(concatMode, baseline.getCreatorSqlMode(),
                "the build must RECORD the originating parser mode for the reload");

        LogicalPlan reloadedDefault = SPMPlanner.rebuildParameterizedBindPlan(sql, SqlModeHelper.MODE_DEFAULT);
        LogicalPlan reloadedCaptured = SPMPlanner.rebuildParameterizedBindPlan(sql, concatMode);
        Assertions.assertNotNull(reloadedCaptured);
        Assertions.assertNotEquals(reloadedDefault.toSpmDigest(),
                reloadedCaptured.toSpmDigest(),
                "CONCAT semantics must survive the reload (the parse is mode-dependent)");
    }

    // ==================== helpers ====================

    /** The projection of the first derived table / subquery alias in the tree. */
    private static LogicalProject<?> findDerivedProject(Plan plan) {
        if (plan instanceof LogicalSubQueryAlias<?> && plan.child(0) instanceof LogicalProject) {
            return (LogicalProject<?>) plan.child(0);
        }
        for (Plan child : plan.children()) {
            LogicalProject<?> found = findDerivedProject(child);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    /** Concatenates the SQL text of every expression, recursing into subquery plans. */
    private static String allExprSqls(LogicalPlan plan) {
        StringBuilder sb = new StringBuilder();
        collectExprSqls(plan, sb);
        return sb.toString();
    }

    private static void collectExprSqls(Plan plan, StringBuilder sb) {
        for (Expression expr : plan.getExpressions()) {
            sb.append(expr.toSql()).append('\n');
        }
        for (Plan child : plan.children()) {
            collectExprSqls(child, sb);
        }
    }

    /** Like allExprSqls but also recurses into subquery PLANS. */
    private static String allExprSqlsDeep(LogicalPlan plan) {
        StringBuilder sb = new StringBuilder();
        collectExprSqlsDeep(plan, sb);
        return sb.toString();
    }

    private static void collectExprSqlsDeep(Plan plan, StringBuilder sb) {
        for (Expression expr : plan.getExpressions()) {
            collectExprSql(expr, sb);
        }
        for (Plan child : plan.children()) {
            collectExprSqlsDeep(child, sb);
        }
    }

    private static void collectExprSql(Expression expr, StringBuilder sb) {
        sb.append(expr.toString()).append('\n');
        if (expr instanceof SubqueryExpr) {
            collectExprSqlsDeep(((SubqueryExpr) expr).getQueryPlan(), sb);
        }
        for (Expression child : expr.children()) {
            collectExprSql(child, sb);
        }
    }
}
