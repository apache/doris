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

import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.View;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.hint.DistributeHint;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.rules.exploration.join.JoinReorderContext;
import org.apache.doris.nereids.spm.builder.SPMExprSqlBuilder;
import org.apache.doris.nereids.spm.builder.SQLRelation;
import org.apache.doris.nereids.spm.manager.BaselineManager;
import org.apache.doris.nereids.spm.manager.BaselineManagerTestAccess;
import org.apache.doris.nereids.spm.matcher.SPMAstCheckVisitor;
import org.apache.doris.nereids.spm.placeholder.SpmConstList;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.spm.placeholder.TestSPMPlaceholderBuilder;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.MarkJoinSlotReference;
import org.apache.doris.nereids.trees.expressions.MatchPhrase;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.functions.agg.GroupConcat;
import org.apache.doris.nereids.trees.expressions.functions.agg.MultiDistinctGroupConcat;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.DistributeType;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalUsingJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalView;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Regression tests for the matching-safety / rendering fixes: every node state that
 * lives OUTSIDE expressions()/children() (subquery limits, TVF properties, positional
 * alias lists, CTE recursion, UnboundStar REPLACE payloads, window frames, MARK state)
 * must either take part in the Level 3 match exactly or the query must not match at all
 * - a false match would replay the captured value and change results.
 */
public class SPMMatchingSafetyTest {

    private static LogicalPlan parse(String sql) {
        return (LogicalPlan) new NereidsParser().parseSingle(sql);
    }

    /** Two trees match only when their ONLY difference is a placeholder-able value. */
    private static boolean matches(String bindSql, String userSql) {
        LogicalPlan bind = parse(bindSql);
        LogicalPlan user = parse(userSql);
        // sanity: the coarse digest must not be trusted to reject these (it may or may
        // not differ); Level 3 is the authoritative check
        return SPMPlanTreeSupport.check(bind, user, new HashMap<Long, Expression>());
    }

    /** As matches, but the bind side goes through the PRODUCTION
     * parameterization (a raw parse carries no placeholders at all). */
    private static boolean matchesParameterized(String bindSql, String userSql) throws Exception {
        BaselinePlan baseline = SpmPlannerTestAccess.buildBaseline(new SPMPlanner(), bindSql, bindSql);
        return SPMPlanTreeSupport.check(baseline.getParameterizedBindPlan(), parse(userSql),
                new HashMap<Long, Expression>());
    }

    // ==================== observations ====================

    @Test
    public void testUnorderedOrPairingBacktracksForALaterPlaceholderUse() throws Exception {
        String bind = "SELECT (a = 1 OR a = 2) AS c FROM t WHERE a = 1";
        Assertions.assertTrue(matchesParameterized(bind,
                "SELECT (a = 3 OR a = 4) AS c FROM t WHERE a = 4"),
                "a pairing that satisfies BOTH placeholder uses must be found");
        // The SELECT-list literal and the WHERE literal of the bind tree are
        // INDEPENDENT placeholders (different projection-item / no-item scopes), so a
        // variant that changes each site independently is a legitimate match - the old
        // identity shared one id between the two sites and rejected it.
        Assertions.assertTrue(matchesParameterized(bind,
                "SELECT (a = 3 OR a = 4) AS c FROM t WHERE a = 5"),
                "the projection and the predicate occurrences are separate placeholders");
        // With the OCCURRENCE path in the placeholder identity (round-58), the two equal
        // conjuncts are INDEPENDENT slots of one root - exactly like two ON clauses of one
        // join - so a variant that varies them separately is a legitimate match.
        String repeated = "SELECT * FROM t WHERE (a + 2) > 3 AND (a + 2) > 3";
        Assertions.assertTrue(matchesParameterized(repeated,
                "SELECT * FROM t WHERE (a + 5) > 3 AND (a + 5) > 3"),
                "the same value at both occurrences matches");
        Assertions.assertTrue(matchesParameterized(repeated,
                "SELECT * FROM t WHERE (a + 5) > 3 AND (a + 6) > 3"),
                "the two occurrences are separate placeholder slots: varying them"
                        + " independently must stay matchable");
    }

    @Test
    public void testDerivedOutputLabelStaysMatchableAndIsRealignedAtReplay() throws Exception {
        String bind = "SELECT k + 1 FROM t";
        Assertions.assertTrue(matchesParameterized(bind, "SELECT k + 1 FROM t"),
                "identical derived labels match");
        Assertions.assertTrue(matchesParameterized(bind, "SELECT k + 2 FROM t"),
                "a value variant under a DERIVED label must stay matchable: the replay"
                        + " hands the caller's own label back (alignRootOutputLabels)");
        Assertions.assertTrue(matchesParameterized("SELECT k + 1 AS v FROM t",
                "SELECT k + 2 AS v FROM t"),
                "an EXPLICIT alias pins the header, so value variants stay matchable");
        // the replay side of the contract: the rewritten tree exposes the CALLER's
        // labels (the frozen text pinned the captured "k + 1"), position by position
        LogicalPlan rewritten = parse("SELECT (k + 2) AS `k + 1` FROM t");
        LogicalPlan user = parse("SELECT k + 2 FROM t");
        LogicalPlan aligned = SPMPlanTreeSupport.alignRootOutputLabels(rewritten, user);
        UnboundAlias alignedItem = findUnboundAlias(aligned);
        Assertions.assertEquals("k + 2", alignedItem.getAlias().orElse(null),
                "the caller's derived text must replace the captured label: " + aligned);
        Assertions.assertTrue(alignedItem.isNameFromChild(),
                "the caller's own label is derived, so the replacement stays derived");
        // an EXPLICIT caller alias wins as well (an alias already equal stays untouched)
        LogicalPlan explicitAligned = SPMPlanTreeSupport.alignRootOutputLabels(
                rewritten, parse("SELECT k + 2 AS total FROM t"));
        UnboundAlias explicitItem = findUnboundAlias(explicitAligned);
        Assertions.assertEquals("total", explicitItem.getAlias().orElse(null));
        Assertions.assertFalse(explicitItem.isNameFromChild());
        // arity mismatch (SELECT * keeps the star as ONE item) leaves the tree alone
        Assertions.assertSame(rewritten,
                SPMPlanTreeSupport.alignRootOutputLabels(rewritten, parse("SELECT * FROM t")));
    }

    /**
     * Round-65 review: SpmConstList must be conservatively NULLABLE, like SpmConstVar.
     * A NOT NULL comparand against a NULL-CONTAINING list is nullable (k IN (1, NULL)
     * evaluates to NULL for a non-matching k), so the enabled
     * NullableDependentExpressionRewrite must NOT fold a surrounding
     * COALESCE(k IN (1, NULL), false) while the frozen plan is decompiled. With
     * AlwaysNotNullable, InPredicate.nullable() was false, the COALESCE disappeared from
     * the frozen projection, and even the IDENTICAL replay returned NULL instead of
     * false.
     */
    @Test
    public void testListPlaceholderKeepsItsInPredicateNullable() {
        SpmConstList integerList = SpmConstList.of(1L,
                List.of(new IntegerLiteral(1), new NullLiteral()));
        Assertions.assertTrue(integerList.nullable(),
                "the IN-list marker is nullable: the substituted list may hold NULL");
        Assertions.assertTrue(new InPredicate(new SlotReference("k", IntegerType.INSTANCE, false),
                        List.of(integerList)).nullable(),
                "a NOT NULL comparand with a NULL-containing list is nullable");
        // the NVL shape of the same contract (NVL(k IN (1, NULL), false))
        SpmConstList stringList = SpmConstList.of(2L,
                List.of(new StringLiteral("a"), new NullLiteral()));
        Assertions.assertTrue(stringList.nullable());
    }

    /**
     * Round-65 review #2: an ordinary derived-table alias's DECLARED column list
     * (`FROM (...) s(x, y)`) pins the caller-visible labels. The peel used to drop
     * s(x, y) and derive the inner projection's [a, b], and alignRootOutputLabels then
     * renamed the correctly frozen [x, y] output to [a, b] - different result metadata
     * even for an IDENTICAL query. The parser does not accept the positional list
     * syntax, so the caller tree is built directly (the shape a WITH alias query / a
     * decompiled SubQueryAlias carries).
     */
    @Test
    public void testDerivedTableColumnListPinsTheCallerLabels() {
        LogicalPlan derived = new LogicalSubQueryAlias<Plan>("s",
                Optional.of(List.of("x", "y")), parse("SELECT k AS a, v AS b FROM t"));
        LogicalProject<?> starProject = (LogicalProject<?>) parse("SELECT * FROM t").child(0);
        LogicalPlan user = new UnboundResultSink<>(new LogicalProject<>(
                List.of(starProject.getProjects().get(0)), derived));

        LogicalPlan identical = parse(
                "SELECT a AS `x`, b AS `y` FROM (SELECT k AS a, v AS b FROM t) s");
        Assertions.assertSame(identical,
                SPMPlanTreeSupport.alignRootOutputLabels(identical, user),
                "an identical replay must keep the declared [x, y] labels untouched");
        // whatever the frozen list pinned, the caller's DECLARED list is the header the
        // realignment must hand back
        LogicalPlan rendered = parse(
                "SELECT a AS `p1`, b AS `p2` FROM (SELECT k AS a, v AS b FROM t) s");
        Assertions.assertEquals(List.of("x", "y"),
                visibleRootLabels(SPMPlanTreeSupport.alignRootOutputLabels(rendered, user)),
                "the declared column list must realign the replay's headers");
    }

    /**
     * Round-65 review #3: a WITH nested inside a derived relation shadows its binding
     * for ITS OWN subtree only. Collecting the inner `c` into the SHARED scope leaked
     * it into the sibling expansion: in
     * WITH c AS (SELECT k AS a FROM t)
     * SELECT * FROM (WITH c AS (SELECT v AS b FROM u) SELECT * FROM c) s CROSS JOIN c
     * the right-side `c` reference resolved to the INNER definition, the derivation
     * returned [b, b] instead of the caller's [b, a], and the alignment replaced the
     * correct frozen headers with those wrong names.
     */
    @Test
    public void testNestedWithShadowsOnlyItsOwnSubtree() {
        LogicalPlan user = parse("WITH c AS (SELECT k AS a FROM t)"
                + " SELECT * FROM (WITH c AS (SELECT v AS b FROM u) SELECT * FROM c) s"
                + " CROSS JOIN c");
        LogicalPlan rendered = parse("WITH c AS (SELECT k AS a FROM t)"
                + " SELECT b AS `p1`, a AS `p2` FROM t CROSS JOIN u");
        LogicalPlan aligned = SPMPlanTreeSupport.alignRootOutputLabels(rendered, user);
        Assertions.assertEquals(List.of("b", "a"), visibleRootLabels(aligned),
                "the sibling reference keeps the OUTER c binding [b, a]: " + aligned);
    }

    /**
     * Round-65 review #5: the items BEFORE an open-tail star may be stars themselves.
     * In `SELECT s.*, u.*, 9 AS z FROM (SELECT k + 1, v + 1 FROM t) s CROSS JOIN u`
     * (u of unknown width) both s.* labels must realign the frozen positions: the old
     * positional mapping read outputLabelOf(s.*) == null at the first position and
     * pushed every following position behind the open star into the unknown tail, so
     * neither leading label realigned - the replay reported `k + 1, v + 1` while
     * computing `k + 2, v + 2`.
     */
    @Test
    public void testPrecedingStarsRealignBeforeTheOpenTail() {
        LogicalPlan user = parse("SELECT s.*, u.*, 9 AS z"
                + " FROM (SELECT k + 2, v + 2 FROM t) s CROSS JOIN u");
        LogicalPlan frozen = parse("SELECT (k + 1) AS `k + 1`, (v + 1) AS `v + 1`,"
                + " (w) AS `w`, (9) AS `z` FROM t CROSS JOIN u");
        LogicalPlan aligned = SPMPlanTreeSupport.alignRootOutputLabels(frozen, user);
        Assertions.assertEquals(List.of("k + 2", "v + 2", "w", "z"),
                visibleRootLabels(aligned),
                "both preceding stars must realign the frozen positions: " + aligned);
    }

    /**
     * Round-52 #3: a MARK join exposes its mark slot AFTER the preserved side (see
     * LogicalJoin#computeAsteriskOutput), so a star over such a join must derive the
     * mark's label too. Omitting it left the caller's derived list SHORTER than the
     * frozen sink's, and a literal-variant match (k + 1 -> k + 2) then failed the
     * arity check and kept reporting the captured `k + 1` header instead of the
     * caller's own label.
     */
    @Test
    public void testMarkJoinStarDerivesTheMarkLabel() {
        LogicalJoin<LogicalPlan, LogicalPlan> markSemi = new LogicalJoin<>(
                JoinType.LEFT_SEMI_JOIN, ExpressionUtils.EMPTY_CONDITION,
                ExpressionUtils.EMPTY_CONDITION, ExpressionUtils.EMPTY_CONDITION,
                new DistributeHint(DistributeType.NONE),
                Optional.of(new MarkJoinSlotReference("mark")),
                parse("SELECT k + 2 FROM t"), relation("u"), new JoinReorderContext());
        LogicalPlan starSource = (LogicalPlan) parse("SELECT * FROM t").child(0);
        LogicalPlan user = new UnboundResultSink<>(new LogicalProject<>(
                List.of(((LogicalProject<?>) starSource).getProjects().get(0)), markSemi));
        LogicalPlan rendered = parse("SELECT (k + 1) AS `k + 1`, (k > 0) AS `mark` FROM t");
        LogicalPlan aligned = SPMPlanTreeSupport.alignRootOutputLabels(rendered, user);
        List<String> labels = new ArrayList<>();
        collectProjectLabels(aligned, labels);
        Assertions.assertTrue(labels.contains("k + 2"),
                "the preserved side's derived label must replace the captured one: "
                        + labels);
        Assertions.assertTrue(labels.contains("mark"),
                "the mark slot keeps its own label: " + labels);

        // A CROSS MARK join (an uncorrelated EXISTS folded to a cross join with a mark
        // slot) exposes BOTH sides' columns and then the mark: its star must derive all
        // three labels with the mark LAST (round-52 #3 also covers this shape).
        LogicalJoin<LogicalPlan, LogicalPlan> crossMark = new LogicalJoin<>(
                JoinType.CROSS_JOIN, ExpressionUtils.EMPTY_CONDITION,
                ExpressionUtils.EMPTY_CONDITION, ExpressionUtils.EMPTY_CONDITION,
                new DistributeHint(DistributeType.NONE),
                Optional.of(new MarkJoinSlotReference("mark")),
                parse("SELECT k + 2 FROM t"), parse("SELECT v FROM u"),
                new JoinReorderContext());
        LogicalPlan crossUser = new UnboundResultSink<>(new LogicalProject<>(
                List.of(((LogicalProject<?>) starSource).getProjects().get(0)), crossMark));
        LogicalPlan crossRendered = parse(
                "SELECT (k + 1) AS `k + 1`, (v) AS `v`, (k > 0) AS `mark` FROM t");
        LogicalPlan crossAligned = SPMPlanTreeSupport.alignRootOutputLabels(
                crossRendered, crossUser);
        List<String> crossLabels = new ArrayList<>();
        collectProjectLabels(crossAligned, crossLabels);
        Assertions.assertTrue(crossLabels.contains("k + 2"),
                "the CROSS MARK star's left side derives the caller's label: "
                        + crossLabels);
        Assertions.assertTrue(crossLabels.contains("mark"),
                "the CROSS MARK star includes the mark label: " + crossLabels);
    }

    @Test
    public void testProjectedCaseFixesNullBranchesAndKeepsComparisonMarkers() throws Exception {
        String bind = "SELECT k > 0 OR n AS c"
                + " FROM (SELECT k, CASE WHEN k = 0 THEN NULL ELSE NULL END AS n FROM t) s";
        BaselinePlan baseline = SpmPlannerTestAccess.buildBaseline(new SPMPlanner(), bind, bind);
        CaseWhen caseWhen = findCaseWhen(baseline.getParameterizedBindPlan());
        Assertions.assertNotNull(caseWhen);
        List<SpmConstVar> markers = new ArrayList<>();
        collectConstVars(caseWhen, markers);
        Assertions.assertEquals(3, markers.size(), "comparison and two fixed NULL branches");
        Assertions.assertEquals("0", markers.get(0).getValue().toSql());
        for (SpmConstVar branch : markers.subList(1, 3)) {
            Assertions.assertTrue(branch.getValue().isNullLiteral());
            Assertions.assertFalse(branch.isNullReplaceable());
        }
        Assertions.assertEquals(4, SPMPlanTreeSupport.collectPlaceholderIds(
                baseline.getParameterizedBindPlan()).size());
        SPMFixedLiteralAssertions.assertFixedNull(bind);
    }

    /** The first CaseWhen of a plan tree (see the projected all-NULL CASE assertions). */
    private static CaseWhen findCaseWhen(Plan plan) {
        for (Expression expression : plan.getExpressions()) {
            CaseWhen found = findCaseWhen(expression);
            if (found != null) {
                return found;
            }
        }
        for (Plan child : plan.children()) {
            CaseWhen found = findCaseWhen(child);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static CaseWhen findCaseWhen(Expression expression) {
        if (expression instanceof CaseWhen) {
            return (CaseWhen) expression;
        }
        for (Expression child : expression.children()) {
            CaseWhen found = findCaseWhen(child);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    /** Every scalar placeholder inside one expression (see the CASE marker assertions). */
    private static void collectConstVars(Expression expression, List<SpmConstVar> out) {
        if (expression instanceof SpmConstVar) {
            out.add((SpmConstVar) expression);
            return;
        }
        for (Expression child : expression.children()) {
            collectConstVars(child, out);
        }
    }

    /**
     * Round-66 review #2: a QUALIFIED EXCEPT entry names a RELATION, not just a column.
     * With `SELECT * EXCEPT(u.k) FROM (SELECT k, v + 1 AS z FROM t) d CROSS JOIN u` the
     * derivation is the prefix [k, z] plus u's unknown-width tail; outputLabelOf(u.k) is
     * only `k`, so the name-based removal deleted D's k from the prefix and the
     * realignment reported [z, z, q] - even for identical SQL.
     */
    @Test
    public void testQualifiedExceptKeepsTheDerivedColumn() {
        LogicalPlan user = parse("SELECT * EXCEPT(u.k)"
                + " FROM (SELECT k, v + 1 AS z FROM t) d CROSS JOIN u");
        LogicalPlan frozen = parse("SELECT k AS `k`, (v + 1) AS `z`, (q) AS `q`"
                + " FROM (SELECT k, v + 1 AS z FROM t) d CROSS JOIN u");
        Assertions.assertSame(frozen,
                SPMPlanTreeSupport.alignRootOutputLabels(frozen, user),
                "an identical replay must keep [k, z, q]: the qualified exclusion addresses"
                        + " u's column, not the derived prefix's k");
    }

    /**
     * Round-66 review #3: recursion detection must key on the BINDING identity. A
     * name-keyed set shared across derived scopes declared the legal nested shadowing
     * query recursive: expanding the outer `c` added the NAME, so the DIFFERENT inner
     * binding could not enter the set and the baseline could not be used at all.
     */
    @Test
    public void testNestedShadowingCteUsesItsOwnBinding() {
        LogicalPlan user = parse("WITH c AS (WITH c AS (SELECT k + 1 FROM t) SELECT * FROM c)"
                + " SELECT * FROM c");
        LogicalPlan frozen = parse(
                "WITH c AS (SELECT k + 1 AS `k + 1` FROM t) SELECT * FROM c");
        Assertions.assertSame(frozen,
                SPMPlanTreeSupport.alignRootOutputLabels(frozen, user),
                "the inner shadowing binding is a DIFFERENT declaration: it must expand");
        // a TRUE self-reference still declines (the SAME binding re-enters the guard)
        LogicalPlan recursive = parse("WITH c AS (SELECT * FROM c) SELECT * FROM c");
        LogicalPlan recursiveFrozen = parse(
                "WITH c AS (SELECT k AS `k` FROM t) SELECT * FROM c");
        RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                () -> SPMPlanTreeSupport.alignRootOutputLabels(recursiveFrozen, recursive));
        Assertions.assertTrue(failure.getMessage() != null
                        && failure.getMessage().contains("recursive"),
                String.valueOf(failure.getMessage()));
    }

    /**
     * Round-66 review #4: a bare integer GROUP BY key is an ORDINAL (a positional
     * reference resolved by bindWithOrdinal), not the SELECT item's literal value.
     * Parameterizing it also recorded a group-by MIRROR that the SELECT literal then
     * reused: `SELECT 1 AS c, count(*) FROM t GROUP BY 1` recorded ph1=1 from the group
     * expression during matching, and the output expression rejected the caller's ph1=2,
     * so the valid `SELECT 2 AS c ... GROUP BY 1` variant never hit its own baseline.
     */
    @Test
    public void testGroupByOrdinalStaysPositional() throws Exception {
        String bind = "SELECT 1 AS c, count(*) AS n FROM t GROUP BY 1";
        Assertions.assertTrue(matchesParameterized(bind,
                "SELECT 2 AS c, count(*) AS n FROM t GROUP BY 1"),
                "the ordinal is a position reference: the SELECT literal stays an"
                        + " independent placeholder");
        BaselinePlan baseline = SpmPlannerTestAccess.buildBaseline(
                new SPMPlanner(), bind, bind);
        Assertions.assertEquals(1,
                countOccurrences(baseline.getParameterizedBindPlan().treeString(), "SpmConstVar("),
                "only the SELECT literal is parameterized; the ordinal stays concrete");
        // The regression suite covers preservation of the ordinal through frozen SQL replay.
    }

    /**
     * The root-VISIBLE labels of a replay tree: descend through the non-output wrappers
     * (the WITH node above a query block) and read the output list the caller receives.
     */
    private static List<String> visibleRootLabels(Plan plan) {
        Plan node = plan;
        while (node != null && !(node instanceof LogicalProject)
                && node.children().size() == 1) {
            node = node.child(0);
        }
        List<String> labels = new ArrayList<>();
        if (node instanceof LogicalProject) {
            for (var item : ((LogicalProject<?>) node).getProjects()) {
                if (item instanceof UnboundAlias) {
                    labels.add((String) ((UnboundAlias) item).getAlias().orElse(null));
                } else if (item instanceof Alias) {
                    labels.add(((Alias) item).getName());
                } else if (item instanceof Slot) {
                    labels.add(((Slot) item).getName());
                } else {
                    labels.add(String.valueOf(item));
                }
            }
        }
        return labels;
    }

    /** Every project item's own label (explicit alias, derived text or column name). */
    private static void collectProjectLabels(Plan plan, List<String> labels) {
        if (plan instanceof LogicalProject) {
            for (var item : ((LogicalProject<?>) plan).getProjects()) {
                if (item instanceof UnboundAlias) {
                    labels.add((String) ((UnboundAlias) item).getAlias().orElse(null));
                } else if (item instanceof Slot) {
                    labels.add(((Slot) item).getName());
                } else {
                    labels.add(String.valueOf(item));
                }
            }
        }
        for (Plan child : plan.children()) {
            collectProjectLabels(child, labels);
        }
    }

    /**
     * Round-52 #4/#5: the USING star derivation follows the ANALYZER - ONE merged
     * column per key, named after the merge-source side's own column (identifier-case
     * rules: USING(k) binds a column aliased `K`), and only the PRESERVED side's
     * remaining columns for a SEMI / ANTI join (BindExpression builds its asterisk
     * output from join.getAsteriskOutput(), which returns that child alone). The old
     * derivation compared the raw `k` case-sensitively and appended both key copies /
     * both sides' columns, so five labels faced three frozen outputs and the arity
     * mismatch kept the captured `v + 1` header.
     */
    @Test
    public void testUsingJoinStarLabelsFollowTheAnalyzer() {
        LogicalPlan rendered = parse(
                "SELECT (k) AS `K`, (k + 1) AS `v + 1`, (k) AS `x` FROM t");
        LogicalPlan inner = parse("SELECT * FROM (SELECT id AS K, v + 2 FROM t) s"
                + " INNER JOIN (SELECT id AS K, x FROM u) r USING(k)");
        LogicalPlan aligned = SPMPlanTreeSupport.alignRootOutputLabels(rendered, inner);
        List<String> labels = new ArrayList<>();
        collectProjectLabels(aligned, labels);
        Assertions.assertTrue(labels.contains("v + 2"),
                "one merged key + the preserved side's labels: " + labels);

        LogicalPlan rightRendered = parse("SELECT (k) AS `K`, (k) AS `x + 1` FROM t");
        LogicalPlan rightSemi = parse("SELECT * FROM (SELECT id AS K, v + 2 FROM t) s"
                + " RIGHT SEMI JOIN (SELECT id AS K, x + 2 FROM u) r USING(k)");
        LogicalPlan rightAligned = SPMPlanTreeSupport.alignRootOutputLabels(
                rightRendered, rightSemi);
        List<String> rightLabels = new ArrayList<>();
        collectProjectLabels(rightAligned, rightLabels);
        Assertions.assertTrue(rightLabels.contains("x + 2"),
                "a RIGHT SEMI USING star exposes only the RIGHT side's labels: "
                        + rightLabels);

        // the mirrored LEFT direction: the merged key + the LEFT side's remaining
        // columns only - the discarded right side must not contribute labels
        LogicalPlan leftRendered = parse("SELECT (k) AS `K`, (k) AS `v + 1` FROM t");
        LogicalPlan leftSemi = parse("SELECT * FROM (SELECT id AS K, v + 2 FROM t) s"
                + " LEFT SEMI JOIN (SELECT id AS K, x + 2 FROM u) r USING(k)");
        LogicalPlan leftAligned = SPMPlanTreeSupport.alignRootOutputLabels(
                leftRendered, leftSemi);
        List<String> leftLabels = new ArrayList<>();
        collectProjectLabels(leftAligned, leftLabels);
        Assertions.assertTrue(leftLabels.contains("v + 2"),
                "a LEFT SEMI USING star exposes only the LEFT side's labels: "
                        + leftLabels);
        Assertions.assertFalse(leftLabels.contains("x + 2"),
                "the discarded right side contributes no label: " + leftLabels);
    }

    /**
     * Round-52 #6: a `* REPLACE(expr AS name)` payload renames its target position to
     * the ALIAS name - BindExpression substitutes the matching column's item with the
     * Alias, so the caller's own header is `k` even when the underlying column is
     * aliased `K`. Applying only the EXCEPT payload left the underlying `K`, and
     * alignRootOutputLabels renamed the frozen `k` output to `K` even for an identical
     * replay.
     */
    @Test
    public void testReplacedStarPayloadReportsTheAliasName() {
        LogicalPlan rendered = parse(
                "SELECT id + 1 AS `k` FROM (SELECT id AS K FROM t) s");
        LogicalPlan user = parse(
                "SELECT * REPLACE(K + 1 AS k) FROM (SELECT id AS K FROM t) s");
        LogicalPlan aligned = SPMPlanTreeSupport.alignRootOutputLabels(rendered, user);
        UnboundAlias item = findUnboundAlias(aligned);
        Assertions.assertEquals("k", item.getAlias().orElse(null),
                "the caller's header is the REPLACE alias, not the underlying label: "
                        + aligned);
    }

    @Test
    public void testManualPlanWithRenamedAliasIsRejected() {
        RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                () -> SpmPlannerTestAccess.buildBaseline(new SPMPlanner(),
                        "SELECT * FROM t a WHERE a.k = 1",
                        "SELECT * FROM t b WHERE b.k = 1"));
        // the renamed alias is rejected by the divergence guard (the conjunct
        // texts no longer match) or - when that guard is not reached - by the placeholder
        // alignment; both messages say "cannot align"
        Assertions.assertTrue(failure.getMessage() != null
                        && failure.getMessage().contains("align"),
                failure.getMessage());
    }

    /**
     * The REPLACE payload and the EXCEPT list of a star live OUTSIDE children(), so the
     * output-text comparison must still record their slot COMPONENTS: the bare excepted
     * slot renders through UnboundSlot#computeToSql, where `a.b` (ONE dotted component)
     * and the qualified reference a.b (two components) coincide - a manual plan could
     * exclude / replace the OTHER column while the output texts matched.
     */
    @Test
    public void testStarPayloadSlotComponentsAreCompared() throws Exception {
        RuntimeException exceptFailure = Assertions.assertThrows(RuntimeException.class,
                () -> SpmPlannerTestAccess.buildBaseline(new SPMPlanner(),
                        "SELECT * EXCEPT(`a.b`) FROM t a",
                        "SELECT * EXCEPT(a.b) FROM t a"));
        Assertions.assertTrue(exceptFailure.getMessage() != null
                        && exceptFailure.getMessage().contains("align"),
                "EXCEPT(`a.b`) must not align with EXCEPT(a.b): " + exceptFailure.getMessage());

        RuntimeException replaceFailure = Assertions.assertThrows(RuntimeException.class,
                () -> SpmPlannerTestAccess.buildBaseline(new SPMPlanner(),
                        "SELECT * REPLACE(a.b AS x) FROM t a",
                        "SELECT * REPLACE(`a.b` AS x) FROM t a"));
        Assertions.assertTrue(replaceFailure.getMessage() != null
                        && replaceFailure.getMessage().contains("align"),
                "REPLACE(a.b AS x) must not align with REPLACE(`a.b` AS x): "
                        + replaceFailure.getMessage());

        // control: the same spelling on both sides still aligns
        Assertions.assertNotNull(SpmPlannerTestAccess.buildBaseline(new SPMPlanner(),
                "SELECT * EXCEPT(`a.b`) FROM t a",
                "SELECT * EXCEPT(`a.b`) FROM t a"));
    }

    // ==================== subquery LIMIT is part of the match ====================

    @Test
    public void testSubqueryLimitIsPartOfMatch() {
        String bind = "SELECT (SELECT sum(x) FROM t2 WHERE k = 1 LIMIT 1) FROM t1 WHERE a = 1";
        Assertions.assertTrue(matches(bind,
                "SELECT (SELECT sum(x) FROM t2 WHERE k = 1 LIMIT 1) FROM t1 WHERE a = 1"),
                "identical subquery limits must match");
        Assertions.assertFalse(matches(bind,
                "SELECT (SELECT sum(x) FROM t2 WHERE k = 1 LIMIT 2) FROM t1 WHERE a = 1"),
                "a different subquery LIMIT must not match (the captured limit would be replayed)");
        // a LIMIT that only differs in the offset is just as significant
        Assertions.assertFalse(matches(
                "SELECT (SELECT sum(x) FROM t2 WHERE k = 1 LIMIT 5 OFFSET 1) FROM t1 WHERE a = 1",
                "SELECT (SELECT sum(x) FROM t2 WHERE k = 1 LIMIT 5 OFFSET 2) FROM t1 WHERE a = 1"),
                "a different subquery OFFSET must not match");
    }

    // ==================== derived-table TopN is part of the match ====================

    /**
     * A derived table's ORDER BY ... LIMIT (LogicalTopN) is not reachable by
     * the positional limit merge once the frozen join order differs from the user's - the
     * limited derived table pairs with the OTHER relation and the class-mismatch guard
     * leaves the captured slice. Nested TopN limits must therefore take part in the exact
     * match, like the nested LOGICAL LIMIT above.
     */
    @Test
    public void testDerivedTableTopNIsPartOfMatch() {
        String bind = "SELECT * FROM (SELECT k FROM t1 ORDER BY k LIMIT 1) d"
                + " JOIN t2 ON d.k = t2.k";
        Assertions.assertTrue(matches(bind,
                "SELECT * FROM (SELECT k FROM t1 ORDER BY k LIMIT 1) d"
                        + " JOIN t2 ON d.k = t2.k"),
                "identical derived-table limits must match");
        Assertions.assertFalse(matches(bind,
                "SELECT * FROM (SELECT k FROM t1 ORDER BY k LIMIT 2) d"
                        + " JOIN t2 ON d.k = t2.k"),
                "a different derived-table ORDER BY ... LIMIT must not match");
        Assertions.assertFalse(matches(
                "SELECT * FROM (SELECT k FROM t1 ORDER BY k LIMIT 5 OFFSET 1) d"
                        + " JOIN t2 ON d.k = t2.k",
                "SELECT * FROM (SELECT k FROM t1 ORDER BY k LIMIT 5 OFFSET 2) d"
                        + " JOIN t2 ON d.k = t2.k"),
                "a different derived-table OFFSET must not match");
    }

    // ==================== TVF properties are part of the match ====================

    @Test
    public void testTvfPropertiesArePartOfMatch() {
        Assertions.assertTrue(matches("SELECT * FROM numbers('number' = '100')",
                "SELECT * FROM numbers('number' = '100')"));
        Assertions.assertFalse(matches("SELECT * FROM numbers('number' = '100')",
                "SELECT * FROM numbers('number' = '10')"),
                "numbers() with different properties must not match (the frozen replay"
                        + " would run the captured properties)");
    }

    @Test
    public void testExpandedUnnestAliasBoundariesArePartOfMatch() {
        String bind = "SELECT u.x AS c FROM unnest([1],[2],[3],[4],[5]) AS u(p,a,b,x,`c, d`)";
        String user = "SELECT u.x AS c FROM unnest([1],[2],[3],[4],[5]) AS u(p,`a, b`,x,c,d)";
        Assertions.assertTrue(matches(bind, bind));
        Assertions.assertFalse(matches(bind, user),
                "the same synthetic first slot and flattened digest do not imply the same x position");
    }

    // ==================== positional subquery/CTE aliases are part of the match ====================

    @Test
    public void testSubQueryColumnAliasesArePartOfMatch() {
        // derived-table alias columns (s(x, y)) are not parse-supported in Doris; the
        // positional alias list exists on CTE definitions
        Assertions.assertTrue(matches("WITH s(x, y) AS (SELECT a, b FROM t) SELECT x FROM s",
                "WITH s(x, y) AS (SELECT a, b FROM t) SELECT x FROM s"));
        Assertions.assertFalse(matches("WITH s(x, y) AS (SELECT a, b FROM t) SELECT x FROM s",
                "WITH s(y, x) AS (SELECT a, b FROM t) SELECT x FROM s"),
                "swapped column aliases bind x to a different child column and must not match");
    }

    // ==================== CTE recursion mode is part of the match ====================

    @Test
    public void testCteRecursionIsPartOfMatch() {
        String recursive = "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL"
                + " SELECT n + 1 FROM r WHERE n < 5) SELECT * FROM r";
        String plain = "WITH r AS (SELECT 1 AS n UNION ALL"
                + " SELECT n + 1 FROM r WHERE n < 5) SELECT * FROM r";
        Assertions.assertTrue(matches(recursive, recursive));
        Assertions.assertFalse(matches(recursive, plain),
                "RECURSIVE changes how the inner r binds (work table vs base table)"
                        + " and must not match");
    }

    // ==================== UnboundStar REPLACE payload is part of the match ====================

    @Test
    public void testUnboundStarReplacePayloadIsPartOfMatch() {
        String sql = "SELECT * REPLACE(k + 1 AS k) FROM t";
        Assertions.assertTrue(matches(sql, sql));
        // Raw literals participate in equality. The parameterized tree may change the value,
        // but changing the operator or the REPLACE target must still fail.
        LogicalPlan parameterized = param(sql);
        Assertions.assertTrue(SPMPlanTreeSupport.check(parameterized, parse(sql.replace("1", "2")), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(parameterized, parse(sql.replace("+", "-")), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(parameterized,
                parse(sql.replace("AS k", "AS j")), new HashMap<>()));
        Assertions.assertFalse(matches("SELECT * REPLACE(k + 1 AS k) FROM t",
                "SELECT * REPLACE(k + 2 AS k) FROM t"),
                "a different REPLACE expression must not replay the captured projection");
        Assertions.assertFalse(matches("SELECT * REPLACE(k + 1 AS k) FROM t",
                "SELECT * REPLACE(k + 1 AS j) FROM t"),
                "a different REPLACE target must not match");
    }

    // ==================== window frame is part of the match ====================

    @Test
    public void testWindowFrameIsPartOfMatch() {
        String one = "SELECT sum(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
                + " AS s FROM t";
        String two = "SELECT sum(x) OVER (ORDER BY y ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)"
                + " AS s FROM t";
        Assertions.assertTrue(matches(one, one));
        Assertions.assertFalse(matches(one, two),
                "a different frame bound must not match (WindowFrame is not an expression"
                        + " child, so the generic comparison cannot see it)");
    }

    // ==================== comparator is a total order (0 is a valid time) ====================

    @Test
    public void testComparatorTotalOrder() {
        BaselinePlan zero = plan(0, 5.0);
        BaselinePlan zeroOtherCost = plan(0, 1.0);
        BaselinePlan unknown = plan(-1, 3.0);
        // 0 vs 0 must compare equal (previously it returned -1 for both directions)
        Assertions.assertEquals(0, BaselineManager.compareCandidates(zero, zeroOtherCost));
        Assertions.assertEquals(0, BaselineManager.compareCandidates(zeroOtherCost, zero));
        // a known (>= 0) time is ordered LAST: the unknown (manual) baseline wins
        Assertions.assertTrue(BaselineManager.compareCandidates(zero, unknown) > 0);
        Assertions.assertTrue(BaselineManager.compareCandidates(unknown, zero) < 0);
        // both unknown -> lower cost wins
        Assertions.assertTrue(
                BaselineManager.compareCandidates(plan(-1, 1.0), plan(-1, 9.0)) < 0);
    }

    private static BaselinePlan plan(long queryTimeMs, double cost) {
        BaselinePlan plan = new BaselinePlan();
        plan.setId(1);
        plan.setQueryTimeMs(queryTimeMs);
        plan.setCost(cost);
        return plan;
    }

    // ==================== bitwise operators render as one token ====================

    @Test
    public void testBitwiseOperatorRendering() {
        SPMExprSqlBuilder builder = new SPMExprSqlBuilder();
        SQLRelation relation = new SQLRelation();
        for (String[] probe : new String[][] {
                {"SELECT 1 FROM t WHERE (a & 1) = 1", "&"},
                {"SELECT 1 FROM t WHERE (a | 1) = 1", "|"},
                {"SELECT 1 FROM t WHERE (a ^ 1) = 1", "^"}}) {
            LogicalPlan parsed = parse(probe[0]);
            // parse wraps the query in a result sink - unwrap to the filter conjunct
            LogicalPlan project = (LogicalPlan) (parsed instanceof LogicalProject
                    ? parsed : parsed.child(0));
            LogicalFilter<?> filter = (LogicalFilter<?>) project.child(0);
            Expression conjunct = filter.getConjuncts().iterator().next();
            String sql = builder.print(conjunct, relation);
            Assertions.assertTrue(sql.contains(" " + probe[1] + " "),
                    "expected '" + probe[1] + "' in: " + sql);
            // the operand must appear exactly once (the old fallback returned the whole
            // expression as the operator token, producing "(a (a & 1) 1)")
            Assertions.assertEquals(1, countOccurrences(sql, "a"),
                    "operand rendered more than once: " + sql);
        }
    }

    private static int countOccurrences(String text, String needle) {
        int count = 0;
        int idx = text.indexOf(needle);
        while (idx >= 0) {
            count++;
            idx = text.indexOf(needle, idx + needle.length());
        }
        return count;
    }

    // ==================== catalog / database namespace is part of the match key ====================

    @Test
    public void testNamespaceIsPartOfMatchKey() {
        LogicalPlan plan = parse("SELECT * FROM t WHERE k = 1");
        String db1 = SPMPlanTreeSupport.namespaceQualified(plan, "internal", "db1").toSpmDigest();
        String db2 = SPMPlanTreeSupport.namespaceQualified(plan, "internal", "db2").toSpmDigest();
        Assertions.assertNotEquals(db1, db2,
                "an unqualified relation must be keyed by the effective catalog/db: the same"
                        + " text under two databases must not share the match key");
        Assertions.assertEquals(db1,
                SPMPlanTreeSupport.namespaceQualified(plan, "internal", "db1").toSpmDigest(),
                "the same namespace must produce the same key");
        // explicitly qualified references stay verbatim: they mean the same table everywhere
        LogicalPlan explicit = parse("SELECT * FROM db9.t WHERE k = 1");
        Assertions.assertEquals(
                SPMPlanTreeSupport.namespaceQualified(explicit, "internal", "db1").toSpmDigest(),
                SPMPlanTreeSupport.namespaceQualified(explicit, "internal", "db2").toSpmDigest(),
                "an explicitly qualified relation must not be re-qualified");
        // relations inside subquery expressions are qualified too
        LogicalPlan subquery = parse(
                "SELECT * FROM u WHERE x IN (SELECT y FROM t)");
        Assertions.assertNotEquals(
                SPMPlanTreeSupport.namespaceQualified(subquery, "internal", "db1").toSpmDigest(),
                SPMPlanTreeSupport.namespaceQualified(subquery, "internal", "db2").toSpmDigest(),
                "subquery-owned relations must be namespace-qualified as well");
    }

    // ==================== CTE aliases are namespace-independent ====================

    @Test
    public void testCteReferencesAreNamespaceIndependent() {
        // the WITH alias binds inside the query itself: the same query means the same
        // thing in every database, so its match key must not depend on the database
        LogicalPlan pureCte = parse("WITH my_cte AS (SELECT 1 AS x) SELECT * FROM my_cte");
        String pureDb1 = SPMPlanTreeSupport.namespaceQualified(pureCte, "internal", "db1")
                .toSpmDigest();
        String pureDb2 = SPMPlanTreeSupport.namespaceQualified(pureCte, "internal", "db2")
                .toSpmDigest();
        Assertions.assertEquals(pureDb1, pureDb2,
                "a CTE reference must not be keyed by the current database");
        Assertions.assertFalse(pureDb1.contains("db1.my_cte"),
                "the CTE alias must stay verbatim in the digest: " + pureDb1);

        // ... but the same text WITHOUT its WITH clause refers to a real table and MUST
        // stay keyed by the database (otherwise db1's baseline would replay db1.c under db2)
        LogicalPlan baseTable = parse("SELECT * FROM my_cte");
        Assertions.assertNotEquals(
                SPMPlanTreeSupport.namespaceQualified(baseTable, "internal", "db1").toSpmDigest(),
                SPMPlanTreeSupport.namespaceQualified(baseTable, "internal", "db2").toSpmDigest(),
                "a real table reference must stay keyed by the database");

        // a name is only exempt where an alias actually binds it: the first alias body
        // cannot see a later alias, so its reference is a base table. A blanket "collect
        // every CTE name of the tree" exemption would key this query namespace-free and
        // re-introduce the cross-database false match.
        LogicalPlan forwardReference = parse(
                "WITH a AS (SELECT * FROM my_cte), my_cte AS (SELECT 1 AS x) SELECT * FROM a");
        Assertions.assertNotEquals(
                SPMPlanTreeSupport.namespaceQualified(forwardReference, "internal", "db1")
                        .toSpmDigest(),
                SPMPlanTreeSupport.namespaceQualified(forwardReference, "internal", "db2")
                        .toSpmDigest(),
                "an alias body must not see a later alias: that reference binds as a base table");

        // an alias body sees the aliases defined before it; the main query sees all of them
        LogicalPlan chain = parse(
                "WITH a AS (SELECT 1 AS x), b AS (SELECT * FROM a) SELECT * FROM b");
        Assertions.assertEquals(
                SPMPlanTreeSupport.namespaceQualified(chain, "internal", "db1").toSpmDigest(),
                SPMPlanTreeSupport.namespaceQualified(chain, "internal", "db2").toSpmDigest(),
                "earlier aliases are visible inside a later alias body");

        // a self reference binds to the WITH clause only in a real recursive CTE; under a
        // plain WITH it is an ordinary base-table reference and must stay qualified
        LogicalPlan plainSelf = parse(
                "WITH r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5)"
                        + " SELECT * FROM r");
        Assertions.assertNotEquals(
                SPMPlanTreeSupport.namespaceQualified(plainSelf, "internal", "db1").toSpmDigest(),
                SPMPlanTreeSupport.namespaceQualified(plainSelf, "internal", "db2").toSpmDigest(),
                "under a plain WITH a self reference binds as a base table");
        LogicalPlan recursive = parse(
                "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5)"
                        + " SELECT * FROM r");
        Assertions.assertEquals(
                SPMPlanTreeSupport.namespaceQualified(recursive, "internal", "db1").toSpmDigest(),
                SPMPlanTreeSupport.namespaceQualified(recursive, "internal", "db2").toSpmDigest(),
                "a WITH RECURSIVE self reference is the work table, not the database's r");

        // expression subqueries inherit the CTE scope of the point they appear in
        LogicalPlan subqueryCte = parse(
                "WITH my_cte AS (SELECT 1 AS x) SELECT (SELECT max(x) FROM my_cte)");
        Assertions.assertEquals(
                SPMPlanTreeSupport.namespaceQualified(subqueryCte, "internal", "db1").toSpmDigest(),
                SPMPlanTreeSupport.namespaceQualified(subqueryCte, "internal", "db2").toSpmDigest(),
                "a CTE reference inside an expression subquery is exempt as well");
    }

    // ==================== ROLLUP / GROUPING SETS digest rendering is rebuild-stable ====================

    /** The (first) LogicalRepeat of a grouping-sets / ROLLUP / CUBE query. */
    private static LogicalRepeat<?> findRepeat(LogicalPlan plan) {
        if (plan instanceof LogicalRepeat) {
            return (LogicalRepeat<?>) plan;
        }
        for (var child : plan.children()) {
            if (child instanceof LogicalPlan) {
                LogicalRepeat<?> found = findRepeat((LogicalPlan) child);
                if (found != null) {
                    return found;
                }
            }
        }
        return null;
    }

    /**
     * Qualifying the child of a LogicalRepeat rebuilds the node; the rebuild must keep
     * the parse-time withInProjection flag, which switches toDigest() between
     * "SELECT outputExpressions FROM child" and a bare "child" rendering. The same
     * rebuild also produces the frozen planSql, so a flipped flag changed the digest /
     * planSql of every ROLLUP baseline on the way in.
     */
    @Test
    public void testRepeatDigestRenderingUnchangedByQualification() {
        for (String sql : List.of(
                "SELECT a, sum(b) FROM t GROUP BY GROUPING SETS ((a, b), (a))",
                "SELECT a, sum(b) FROM t GROUP BY ROLLUP(a, b)",
                "SELECT a, sum(b) FROM t GROUP BY CUBE(a, b)",
                "SELECT DISTINCT a FROM t GROUP BY a, b WITH ROLLUP")) {
            LogicalPlan plan = parse(sql);
            Assertions.assertNotNull(findRepeat(plan), "expected a LogicalRepeat in: " + sql);
            LogicalPlan qualified = SPMPlanTreeSupport.namespaceQualified(plan, "internal", "db1");
            Assertions.assertEquals(plan.toSpmDigest(),
                    qualified.toSpmDigest().replace("internal.db1.", ""),
                    "qualification must not change the digest rendering of: " + sql);
        }
    }

    /**
     * Pin the less common withInProjection=false rendering state as well: the rebuild
     * used to force the flag to true through the grouping-id-values constructor
     * overload and silently dropped the "SELECT ... FROM ..." prefix from the digest.
     */
    @Test
    public void testRepeatWithInProjectionFalseIsKeptByRebuild() {
        LogicalRepeat<?> repeat = findRepeat(parse("SELECT a, sum(b) FROM t GROUP BY ROLLUP(a, b)"));
        Assertions.assertNotNull(repeat);
        LogicalPlan plan = repeat.withInProjection(false);
        LogicalPlan qualified = SPMPlanTreeSupport.namespaceQualified(plan, "internal", "db1");
        Assertions.assertEquals(plan.toSpmDigest(),
                qualified.toSpmDigest().replace("internal.db1.", ""),
                "the LogicalRepeat rebuild must keep withInProjection=false");
    }

    // ==================== cross-block literals / set-operand limits / volatile deps ====================

    /**
     * The same literal at the same position of DIFFERENT query blocks must get DIFFERENT
     * placeholder ids: with one shared id a similar query (outer a=2 / inner a=3) was
     * rejected by the one-value-per-id check and the baseline could never hit.
     */
    @Test
    public void testIndependentLiteralsInSeparateQueryBlocks() {
        LogicalPlan bindPlan = parse(
                "SELECT * FROM t WHERE a = 1 AND EXISTS (SELECT 1 FROM u WHERE a = 1)");
        org.apache.doris.nereids.spm.placeholder.TestSPMPlaceholderBuilder builder =
                new org.apache.doris.nereids.spm.placeholder.TestSPMPlaceholderBuilder();
        LogicalPlan parameterizedBind = SPMPlanTreeSupport.transform(
                bindPlan, expr -> expr.accept(builder, null));
        Assertions.assertEquals(2, builder.getPlaceholderExprs().size(),
                "outer a=1 and inner a=1 have separate ids; literal EXISTS projection is fixed");
        Assertions.assertTrue(SPMPlanTreeSupport.check(parameterizedBind, parse(
                "SELECT * FROM t WHERE a = 1 AND EXISTS (SELECT 1 FROM u WHERE a = 1)"),
                new HashMap<>()), "same values must still match");
        Assertions.assertTrue(SPMPlanTreeSupport.check(parameterizedBind, parse(
                "SELECT * FROM t WHERE a = 2 AND EXISTS (SELECT 1 FROM u WHERE a = 3)"),
                new HashMap<>()),
                "cross-block literals must extract independently (outer a=2 / inner a=3)");
        Map<Long, Expression> values = new HashMap<>();
        Assertions.assertTrue(SPMPlanTreeSupport.check(parameterizedBind, parse(
                "SELECT * FROM t WHERE a = 2 AND EXISTS (SELECT 99 FROM u WHERE a = 3)"), values));
        Assertions.assertEquals(2, values.size());
        Assertions.assertEquals(Set.of("2", "3"),
                values.values().stream().map(Expression::toSql).collect(java.util.stream.Collectors.toSet()));
    }

    @Test
    public void testExistsLiteralOutputsAreIgnored() {
        String query = "SELECT k FROM t WHERE NOT EXISTS (SELECT 1 AS a, NULL AS b FROM u WHERE u.k = t.k)";
        Assertions.assertTrue(matches(query, query.replace("1 AS a, NULL", "'abc' AS a, 3.5")));
        Assertions.assertFalse(matches(query, query.replace("1 AS a", "2 AS x")));
        Assertions.assertFalse(matches(query, query.replace("1 AS a, ", "")));
        Assertions.assertFalse(matches(query, query.replace("1 AS a", "k AS a")));
        Assertions.assertFalse(matches(query, query.replace("1 AS a", "count(*) AS a")));
        Assertions.assertFalse(matches(query, query.replace("u.k =", "u.k <")));
        Assertions.assertFalse(matches(query, query.replace("NOT EXISTS", "EXISTS")));
        Assertions.assertTrue(matches("SELECT k FROM t WHERE EXISTS (SELECT 1)",
                "SELECT k FROM t WHERE EXISTS (SELECT NULL)"));
        String hinted = "SELECT k FROM t WHERE EXISTS (SELECT /*+ SET_VAR(query_timeout=65) */ 1 FROM u)";
        Assertions.assertTrue(matches(hinted, hinted.replace("1 FROM", "2 FROM")));
        Assertions.assertTrue(matches(hinted, hinted.replace("1 FROM", "2 FROM").replace("65", "75")));
        String distinct = query.replace("SELECT 1 AS", "SELECT DISTINCT 1 AS");
        Assertions.assertTrue(matches(distinct, distinct.replace("1 AS a, NULL", "'abc' AS a, 3.5")));
        Assertions.assertFalse(matches(distinct, distinct.replace("1 AS a", "2 AS x")));
        Assertions.assertFalse(matches(distinct, distinct.replace("1 AS a", "k AS a")));
        Assertions.assertFalse(matches(distinct, query.replace("1 AS a", "2 AS a")));
        Assertions.assertFalse(matches(query, distinct.replace("1 AS a", "2 AS a")));
        // Scalar and IN subqueries consume the value. A nested operator may consume
        // or bind a projection too. Compare raw trees so no markers hide the difference.
        for (String sql : List.of(
                "SELECT (SELECT 1 FROM u) FROM t",
                "SELECT k FROM t WHERE k IN (SELECT 1 FROM u)",
                "SELECT k FROM t WHERE EXISTS (SELECT DISTINCT 1 FROM u LIMIT 1)",
                "SELECT k FROM t WHERE EXISTS (SELECT DISTINCT 1 FROM u ORDER BY 1)",
                "SELECT k FROM t WHERE EXISTS (SELECT DISTINCT 1 FROM u GROUP BY k)",
                "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u LIMIT 1)",
                "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u ORDER BY 1)",
                "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u GROUP BY k)",
                "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u UNION ALL SELECT 3 FROM v)")) {
            Assertions.assertFalse(matches(sql, sql.replace("1 FROM", "2 FROM")), sql);
        }
    }

    /**
     * A semantic LIMIT inside a SET OPERAND is a nested query block: the digest masks
     * the value and mergeLimits cannot reach it, so it must be compared exactly or the
     * frozen set silently keeps the captured slice (losing a t1 row for LIMIT 2).
     */
    @Test
    public void testSetOperandLimitIsPartOfMatch() {
        String bind = "(SELECT k FROM t1 LIMIT 1) UNION ALL SELECT k FROM t2";
        Assertions.assertTrue(matches(bind,
                "(SELECT k FROM t1 LIMIT 1) UNION ALL SELECT k FROM t2"),
                "an identical operand LIMIT must still match");
        Assertions.assertFalse(matches(bind,
                "(SELECT k FROM t1 LIMIT 2) UNION ALL SELECT k FROM t2"),
                "a different operand LIMIT must not match (the captured LIMIT 1"
                        + " would be replayed)");
    }

    /** key(...) folds a volatile secret into the plan: baselines using it are refused. */
    @Test
    public void testKeyFunctionBaselineRejected() {
        Assertions.assertThrows(
                org.apache.doris.nereids.exceptions.AnalysisException.class,
                () -> SPMPlanTreeSupport.rejectVolatileFunctionDependencies(
                        parse("SELECT key('kdb', 'k') FROM t1")));
        // a plan without key(...) passes
        SPMPlanTreeSupport.rejectVolatileFunctionDependencies(parse("SELECT a FROM t1"));
    }

    /**
     * Internal SPM writes must parse under MODE_DEFAULT (escapeSQL doubles backslashes,
     * which only decode back in that mode) even when the global session mode is
     * NO_BACKSLASH_ESCAPES.
     */
    @Test
    public void testInternalIoRunsUnderDefaultMode() {
        org.apache.doris.qe.ConnectContext ctx = new org.apache.doris.qe.ConnectContext();
        ctx.setSessionVariable(new SessionVariable());
        ctx.setThreadLocalInfo();
        try {
            ctx.getSessionVariable().setSqlMode(
                    org.apache.doris.qe.SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES);
            Assertions.assertEquals(org.apache.doris.qe.SqlModeHelper.MODE_DEFAULT,
                    BaselineManagerTestAccess.internalIoMode(),
                    "internal writes must not inherit the global NO_BACKSLASH_ESCAPES mode");
        } finally {
            org.apache.doris.qe.ConnectContext.remove();
        }
    }

    // ==================== capture regexes are validated at SET time ====================

    // ==================== SHOW BASELINE PLANS WHERE validation ====================

    @Test
    public void testShowBaselineWhereValidation() {
        // supported shapes still parse
        parse("SHOW BASELINE PLANS WHERE id = 1");
        parse("SHOW BASELINE PLANS WHERE status = 'ENABLED'");
        // the statement-level LIKE form filters by pattern
        parse("SHOW BASELINE PLANS LIKE '%lineitem%'");
        // reversed equality is supported by swapping
        Assertions.assertNotNull(parse("SHOW BASELINE PLANS WHERE 'CAPTURE' = source"));
        // AND / ranges / a column-level LIKE / unknown columns would leave every filter
        // unset and silently return ALL baselines - they must be rejected instead
        Assertions.assertThrows(AnalysisException.class,
                () -> parse("SHOW BASELINE PLANS WHERE bind_sql LIKE '%lineitem%'"));
        Assertions.assertThrows(AnalysisException.class,
                () -> parse("SHOW BASELINE PLANS WHERE bind_sql = 'a' AND status = 'ENABLED'"));
        Assertions.assertThrows(AnalysisException.class,
                () -> parse("SHOW BASELINE PLANS WHERE id > 1"));
        Assertions.assertThrows(AnalysisException.class,
                () -> parse("SHOW BASELINE PLANS WHERE unknown_column = 1"));
        // An equality whose LHS is not one of the supported columns (`1 = 1`,
        // `id + 0 = 1`) used to be read as a LIKE pattern ('1'): the true predicate
        // searched SQL / status / source text for 1 instead of being rejected with the
        // advertised analysis error
        Assertions.assertThrows(AnalysisException.class,
                () -> parse("SHOW BASELINE PLANS WHERE 1 = 1"));
        Assertions.assertThrows(AnalysisException.class,
                () -> parse("SHOW BASELINE PLANS WHERE id + 0 = 1"));
    }

    // ==================== MARK join state is part of the match ====================

    @Test
    public void testMarkSlotLabelSpellingIsPartOfMatch() {
        LogicalPlan bind = parse("SELECT * FROM l INDEX l CROSS MARK JOIN r MARK_SLOT mixed");
        LogicalPlan same = parse("SELECT * FROM l INDEX l CROSS MARK JOIN r MARK_SLOT mixed");
        LogicalPlan changed = parse("SELECT * FROM l INDEX l CROSS MARK JOIN r MARK_SLOT Mixed");
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, same, new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, changed, new HashMap<>()));
    }

    @Test
    public void testMarkJoinStateIsPartOfMatch() {
        LogicalJoin<LogicalPlan, LogicalPlan> markJoin = markJoin(List.of(
                new EqualTo(slot("SELECT a.k FROM a"), slot("SELECT b.k FROM b"))));
        LogicalJoin<LogicalPlan, LogicalPlan> sameMarkJoin = markJoin(List.of(
                new EqualTo(slot("SELECT a.k FROM a"), slot("SELECT b.k FROM b"))));
        LogicalJoin<LogicalPlan, LogicalPlan> otherMarkJoin = markJoin(List.of(
                new EqualTo(slot("SELECT a.k FROM a"), slot("SELECT b.j FROM b"))));
        LogicalJoin<LogicalPlan, LogicalPlan> plainJoin = new LogicalJoin<>(JoinType.CROSS_JOIN,
                relation("a"), relation("b"), new JoinReorderContext());

        Assertions.assertFalse(SPMPlanTreeSupport.check(plainJoin, markJoin,
                new HashMap<Long, Expression>()),
                "a plain CROSS JOIN must not match a CROSS MARK JOIN (row multiplicity differs)");
        Assertions.assertTrue(SPMPlanTreeSupport.check(markJoin, sameMarkJoin,
                new HashMap<Long, Expression>()),
                "two MARK joins with the same mark conjuncts must match");
        Assertions.assertFalse(SPMPlanTreeSupport.check(markJoin, otherMarkJoin,
                new HashMap<Long, Expression>()),
                "different MARK conjuncts must not match");
    }

    private static LogicalJoin<LogicalPlan, LogicalPlan> markJoin(List<Expression> markConjuncts) {
        return new LogicalJoin<>(JoinType.CROSS_JOIN, ExpressionUtils.EMPTY_CONDITION,
                ExpressionUtils.EMPTY_CONDITION, markConjuncts,
                new DistributeHint(DistributeType.NONE),
                Optional.of(new MarkJoinSlotReference("mark")), relation("a"), relation("b"),
                new JoinReorderContext());
    }

    /** The (unbound) relation node of a "SELECT * FROM t"-shaped query. */
    private static LogicalPlan relation(String table) {
        LogicalPlan project = (LogicalPlan) parse("SELECT * FROM " + table).child(0);
        return (LogicalPlan) project.child(0);
    }

    /** The first SELECT item of the given query. */
    private static Expression slot(String sql) {
        LogicalProject<?> project = (LogicalProject<?>) parse(sql).child(0);
        return project.getProjects().get(0);
    }

    // ==================== group_concat uses its dedicated grammar ====================

    @Test
    public void testGroupConcatDedicatedRendering() {
        LogicalProject<?> project = (LogicalProject<?>) parse("SELECT v, k FROM t").child(0);
        Expression value = project.getProjects().get(0);
        Expression key = project.getProjects().get(1);
        SPMExprSqlBuilder builder = new SPMExprSqlBuilder();
        SQLRelation relation = new SQLRelation();
        String valueSql = builder.print(value, relation);
        String keySql = builder.print(key, relation);
        OrderExpression order = new OrderExpression(new OrderKey(key, false, false));

        // separator + ORDER BY -> dedicated form (the old comma-joined form printed the
        // order expression as a third argument: group_concat(v, ',', k DESC))
        GroupConcat withSeparator = new GroupConcat(false, value, new StringLiteral(","), order);
        String sql = builder.renderGroupConcat(withSeparator, relation);
        Assertions.assertEquals("GROUP_CONCAT(" + valueSql
                + " ORDER BY " + keySql + " DESC NULLS LAST SEPARATOR ',')", sql);
        // the rendered text must be accepted by the parser (immediate validation)...
        new NereidsParser().parseSingle("SELECT " + sql + " FROM t");
        // ...and survive the post-reload rebuild, which re-parses the persisted planSql
        // when a baseline is loaded again after an FE restart
        Assertions.assertNotNull(SPMPlanner.rebuildParameterizedBindPlan("SELECT " + sql + " FROM t", 0));

        // ORDER BY without a separator
        GroupConcat orderedOnly = new GroupConcat(false, value, order);
        Assertions.assertEquals(
                "GROUP_CONCAT(" + valueSql + " ORDER BY " + keySql + " DESC NULLS LAST)",
                builder.renderGroupConcat(orderedOnly, relation));

        // two NON-constant value arguments cannot be written down in SQL at all (the
        // analyzer requires the second non-order argument to be a constant separator):
        // such a programmatically-built shape keeps failing the decompile
        MultiDistinctGroupConcat multiDistinct = new MultiDistinctGroupConcat(value, key, order);
        Assertions.assertNull(builder.renderGroupConcat(multiDistinct, relation));
    }

    @Test
    public void testGroupConcatDistinctOrderRendering() {
        LogicalProject<?> project = (LogicalProject<?>) parse("SELECT v, k FROM t").child(0);
        Expression value = project.getProjects().get(0);
        Expression key = project.getProjects().get(1);
        SPMExprSqlBuilder builder = new SPMExprSqlBuilder();
        SQLRelation relation = new SQLRelation();
        String valueSql = builder.print(value, relation);
        String keySql = builder.print(key, relation);
        OrderExpression order = new OrderExpression(new OrderKey(key, false, false));

        // the execution shape of GROUP_CONCAT(DISTINCT v ORDER BY k)
        // (GroupConcat.mustUseMultiDistinctAgg converts it to MultiDistinctGroupConcat):
        // it must be RENDERED - the old implementation returned null here and forced the
        // whole decompile to fall back to the user-supplied plan text
        String distinctOrder = builder.renderGroupConcat(
                new MultiDistinctGroupConcat(value, order), relation);
        Assertions.assertEquals("GROUP_CONCAT(DISTINCT " + valueSql
                + " ORDER BY " + keySql + " DESC NULLS LAST)", distinctOrder);
        // the frozen text must parse and survive the post-reload rebuild
        new NereidsParser().parseSingle("SELECT " + distinctOrder + " FROM t");
        Assertions.assertNotNull(SPMPlanner.rebuildParameterizedBindPlan(
                "SELECT " + distinctOrder + " FROM t", 0));

        // without ORDER BY the dedup contract must still be emitted: the class name is
        // the distinct contract while isDistinct() is false, and GROUP_CONCAT(v) would
        // concatenate the duplicates at replay ("1,1,2" instead of "1,2")
        Assertions.assertEquals("GROUP_CONCAT(DISTINCT " + valueSql + ")",
                builder.renderGroupConcat(new MultiDistinctGroupConcat(value), relation));

        // constant SEPARATOR + ORDER BY
        Assertions.assertEquals("GROUP_CONCAT(DISTINCT " + valueSql
                        + " ORDER BY " + keySql + " DESC NULLS LAST SEPARATOR ',')",
                builder.renderGroupConcat(
                        new MultiDistinctGroupConcat(value, new StringLiteral(","), order), relation));

        // ... while a NON-distinct group_concat keeps its duplicates: no DISTINCT is
        // invented for it
        Assertions.assertEquals("GROUP_CONCAT(" + valueSql + ")",
                builder.renderGroupConcat(new GroupConcat(value), relation));

        // two NON-constant value arguments cannot be written down in SQL at all (the
        // analyzer requires a constant separator): keep rejecting them
        Assertions.assertNull(builder.renderGroupConcat(
                new MultiDistinctGroupConcat(value, key, order), relation));
    }

    // ==================== audit scan SQL: OR-threshold pushdown + internal filter ====================

    // ==================== derived-table (query block) LIMIT is part of the match ====================

    @Test
    public void testDerivedTableLimitIsPartOfMatch() {
        // a derived-table LIMIT/OFFSET has no stable identity outside its query block, so
        // it must be compared EXACTLY: replaying the captured LIMIT 10 OFFSET 1 for a
        // user LIMIT 20 OFFSET 2 would change the result slice
        String bind = "SELECT * FROM (SELECT a FROM t2 WHERE k = 1 LIMIT 10 OFFSET 1) x"
                + " JOIN t1 ON x.a = t1.a";
        Assertions.assertTrue(matches(bind, bind), "identical derived limits must match");
        Assertions.assertFalse(matches(bind,
                "SELECT * FROM (SELECT a FROM t2 WHERE k = 1 LIMIT 20 OFFSET 2) x"
                        + " JOIN t1 ON x.a = t1.a"),
                "a different derived-table LIMIT/OFFSET must not match");
        Assertions.assertFalse(matches(bind,
                "SELECT * FROM (SELECT a FROM t2 WHERE k = 1) x JOIN t1 ON x.a = t1.a"),
                "dropping the derived-table LIMIT must not match");

        // the TOP-LEVEL LIMIT is merged from the user query (mergeLimits): the rewritten
        // plan runs the user's slice, so differing top-level limits stay matchable
        String topLevel = "SELECT * FROM t1 JOIN t2 ON t1.a = t2.a LIMIT 10";
        Assertions.assertTrue(matches(topLevel,
                "SELECT * FROM t1 JOIN t2 ON t1.a = t2.a LIMIT 20"),
                "a top-level LIMIT is adopted from the user query");
    }

    // ==================== scan modifiers are part of the match ====================

    @Test
    public void testPartitionSelectionIsPartOfMatch() {
        String bind = "SELECT * FROM t1 PARTITION(p1) JOIN t2 ON t1.a = t2.a WHERE t1.k = 1";
        Assertions.assertTrue(matches(bind, bind));
        Assertions.assertFalse(matches(bind,
                "SELECT * FROM t1 PARTITION(p2) JOIN t2 ON t1.a = t2.a WHERE t1.k = 1"),
                "a different partition selection must not match (replay would read p1)");
        Assertions.assertFalse(matches(bind,
                "SELECT * FROM t1 JOIN t2 ON t1.a = t2.a WHERE t1.k = 1"),
                "a query without the partition selection must not match a partitioned bind");

        // partition lists are sets: the decompiler emits the selected partitions in
        // partition-id order regardless of how the user ordered them
        Assertions.assertTrue(matches(
                "SELECT * FROM t1 PARTITION(p1, p2) JOIN t2 ON t1.a = t2.a WHERE t1.k = 1",
                "SELECT * FROM t1 PARTITION(p2, p1) JOIN t2 ON t1.a = t2.a WHERE t1.k = 1"),
                "the same partition selection in another order reads the same data");
        Assertions.assertFalse(matches(
                "SELECT * FROM t1 PARTITION(p1, p1) JOIN t2 ON t1.a = t2.a WHERE t1.k = 1",
                "SELECT * FROM t1 PARTITION(p1) JOIN t2 ON t1.a = t2.a WHERE t1.k = 1"),
                "a duplicated partition name must not collapse into a smaller selection");

        // tablet pins are sets too (the decompiler emits them in id order)
        Assertions.assertTrue(matches(
                "SELECT * FROM t1 TABLET(1, 2) JOIN t2 ON t1.a = t2.a WHERE t1.k = 1",
                "SELECT * FROM t1 TABLET(2, 1) JOIN t2 ON t1.a = t2.a WHERE t1.k = 1"),
                "the same tablet selection in another order reads the same data");
        Assertions.assertFalse(matches(
                "SELECT * FROM t1 TABLET(1, 2) JOIN t2 ON t1.a = t2.a WHERE t1.k = 1",
                "SELECT * FROM t1 TABLET(1) JOIN t2 ON t1.a = t2.a WHERE t1.k = 1"),
                "a smaller tablet selection must not match");
    }

    // ==================== user-visible alias identifiers are part of the match ====================

    @Test
    public void testExplicitAliasNameIsPartOfMatch() {
        Assertions.assertTrue(matches("SELECT k AS x FROM t1 WHERE a = 1",
                "SELECT k AS x FROM t1 WHERE a = 1"));
        Assertions.assertFalse(matches("SELECT k AS x FROM t1 WHERE a = 1",
                "SELECT k AS y FROM t1 WHERE a = 1"),
                "a different explicit alias is a different result header and must not match");
    }

    // ==================== two-part relations are keyed by the effective catalog ====================

    @Test
    public void testTwoPartRelationIsKeyedByCatalog() {
        LogicalPlan twoPart = parse("SELECT * FROM db1.t WHERE k = 1");
        Assertions.assertNotEquals(
                SPMPlanTreeSupport.namespaceQualified(twoPart, "cat1", "cur").toSpmDigest(),
                SPMPlanTreeSupport.namespaceQualified(twoPart, "cat2", "cur").toSpmDigest(),
                "db.table resolves relative to the CURRENT catalog: the same text in two"
                        + " catalogs names two different tables");
        Assertions.assertEquals(
                SPMPlanTreeSupport.namespaceQualified(twoPart, "cat1", "cur").toSpmDigest(),
                SPMPlanTreeSupport.namespaceQualified(twoPart, "cat1", "other").toSpmDigest(),
                "a two-part name pins its database: the session database is irrelevant");

        // a three-part name is already complete and stays verbatim
        LogicalPlan threePart = parse("SELECT * FROM cat1.db1.t WHERE k = 1");
        Assertions.assertEquals(
                SPMPlanTreeSupport.namespaceQualified(threePart, "catX", "cur").toSpmDigest(),
                SPMPlanTreeSupport.namespaceQualified(threePart, "catY", "cur").toSpmDigest(),
                "a three-part name carries its own catalog");
    }

    // ==================== capture regex is validated through SQL SET (VariableMgr) ====================

    // ==================== capture interval / batch size ranges ====================

    // ==================== ALTER to the same status is a no-op ====================

    @Test
    public void testAlterToSameStatusIsNoop() {
        BaselineManager manager = BaselineManager.getInstance();
        BaselineManagerTestAccess.clear(manager);
        BaselinePlan plan = new BaselinePlan();
        plan.setBindSql("select 1");
        plan.setBindSqlDigest("d");
        plan.setBindSqlHash(1);
        plan.setPlanSql("select 1");
        plan.setStatus(BaselineStatus.ENABLED);
        long id = manager.createBaseline(plan);
        Assertions.assertTrue(manager.updateStatus(id, BaselineStatus.ENABLED));
        Assertions.assertEquals(BaselineStatus.ENABLED, manager.getBaseline(id).getStatus());
        Assertions.assertTrue(manager.updateStatus(id, BaselineStatus.DISABLED));
        Assertions.assertEquals(BaselineStatus.DISABLED, manager.getBaseline(id).getStatus());
    }

    // ==================== view guard (#10) ====================

    /**
     * A plan referencing a VIEW must be detected so that SPM neither freezes a planSql
     * from it nor replays a matched baseline for it: the replay is planned BEFORE the
     * normal authorization pass and expands the view into its base tables, so
     * authorization would check those base tables instead of the view (a view-only user
     * is denied on them, a base-table user passes the same view query unchecked).
     */
    @Test
    public void testViewRelationIsDetected() {
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        StatementContext statementContext = Mockito.mock(StatementContext.class);
        Mockito.when(ctx.getStatementContext()).thenReturn(statementContext);
        Mockito.when(statementContext.resolveTableWithoutCache(Mockito.anyList(),
                Mockito.any())).thenReturn(Mockito.mock(View.class));
        LogicalPlan viewPlan = parse("SELECT v.a FROM cat.db.v AS v WHERE v.a > 1");
        Assertions.assertTrue(SPMPlanTreeSupport.referencesView(ctx, viewPlan),
                "a view relation must be reported as a view reference");
    }

    @Test
    public void testTableRelationIsNotReportedAsView() {
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        StatementContext statementContext = Mockito.mock(StatementContext.class);
        Mockito.when(ctx.getStatementContext()).thenReturn(statementContext);
        Mockito.when(statementContext.resolveTableWithoutCache(Mockito.anyList(),
                Mockito.any())).thenReturn(Mockito.mock(TableIf.class));
        LogicalPlan tablePlan = parse("SELECT t.a FROM cat.db.t AS t WHERE t.a > 1");
        Assertions.assertFalse(SPMPlanTreeSupport.referencesView(ctx, tablePlan),
                "a plain table must not be reported as a view");
        // a view hidden in a subquery is still a view reference
        Mockito.when(statementContext.resolveTableWithoutCache(Mockito.anyList(),
                Mockito.any())).thenReturn(Mockito.mock(TableIf.class),
                Mockito.mock(View.class));
        LogicalPlan subqueryPlan = parse(
                "SELECT x FROM (SELECT t.a AS x FROM cat.db.t AS t) s JOIN cat.db.v AS v ON s.x = v.a");
        Assertions.assertTrue(SPMPlanTreeSupport.referencesView(ctx, subqueryPlan),
                "a view nested in a join / subquery must be reported as a view reference");
    }

    @Test
    public void testUnresolvableOrUnknownContextIsNotAView() {
        // no statement context: no catalog access, nothing can be resolved -> not a view
        ConnectContext bareCtx = Mockito.mock(ConnectContext.class);
        LogicalPlan plan = parse("SELECT t.a FROM cat.db.t AS t");
        Assertions.assertFalse(SPMPlanTreeSupport.referencesView(bareCtx, plan));
        Assertions.assertFalse(SPMPlanTreeSupport.referencesView(null, plan));
        // an unresolvable relation is left to the normal analysis pass (error reported there)
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        StatementContext statementContext = Mockito.mock(StatementContext.class);
        Mockito.when(ctx.getStatementContext()).thenReturn(statementContext);
        Mockito.when(statementContext.resolveTableWithoutCache(Mockito.anyList(),
                Mockito.any())).thenThrow(new RuntimeException("catalog not ready"));
        Assertions.assertFalse(SPMPlanTreeSupport.referencesView(ctx, plan));
    }

    @Test
    public void testAnalyzedViewNodeIsDetected() {
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        Mockito.when(ctx.getStatementContext()).thenReturn(Mockito.mock(StatementContext.class));
        LogicalView<?> view = Mockito.mock(LogicalView.class);
        Assertions.assertTrue(SPMPlanTreeSupport.referencesView(ctx, view),
                "an analyzed LogicalView node must be reported as a view reference");
    }

    // ==================== view guard: nested statements (#2) ====================

    /**
     * A view behind a CTE body must be reported: the CTE body lives in
     * LogicalCTE.getAliasQueries() / extraPlans(), NOT in children(), so a walk over
     * children() alone would miss it and SPM would freeze the expanded base-table scans -
     * replay would then authorize those base tables instead of the view.
     */
    @Test
    public void testViewBehindCteIsDetected() {
        LogicalPlan ctePlan = parse(
                "WITH c AS (SELECT v.a AS x FROM cat.db.v AS v) SELECT c.x FROM c");
        Assertions.assertTrue(SPMPlanTreeSupport.referencesView(ctxResolving(Set.of("v")), ctePlan),
                "a view inside a CTE body must be reported as a view reference");
        Assertions.assertFalse(SPMPlanTreeSupport.referencesView(ctxResolving(Set.of()), ctePlan),
                "a CTE over base tables is not a view reference");

        LogicalPlan nestedCte = parse("SELECT x FROM (WITH c AS (SELECT v.a AS x FROM cat.db.v AS v)"
                + " SELECT c.x FROM c) s");
        Assertions.assertTrue(SPMPlanTreeSupport.referencesView(ctxResolving(Set.of("v")), nestedCte),
                "a view in a CTE inside a derived table must be reported");
    }

    /**
     * IN / EXISTS / scalar subqueries hold their plan in SubqueryExpr.queryPlan (surfaced
     * through extraPlans() and through the node's expressions, coercions included) - a
     * view behind any of them must reach the view guard as well.
     */
    @Test
    public void testViewBehindSubqueriesIsDetected() {
        ConnectContext viewCtx = ctxResolving(Set.of("v"));
        Assertions.assertTrue(SPMPlanTreeSupport.referencesView(viewCtx,
                parse("SELECT t.a FROM cat.db.t AS t WHERE t.a IN (SELECT v.a FROM cat.db.v AS v)")),
                "a view behind an IN subquery must be reported");
        Assertions.assertTrue(SPMPlanTreeSupport.referencesView(viewCtx,
                parse("SELECT t.a FROM cat.db.t AS t WHERE EXISTS (SELECT 1 FROM cat.db.v AS v"
                        + " WHERE v.a = t.a)")),
                "a view behind an EXISTS subquery must be reported");
        Assertions.assertTrue(SPMPlanTreeSupport.referencesView(viewCtx,
                parse("SELECT (SELECT max(v.a) FROM cat.db.v AS v) AS m FROM cat.db.t AS t")),
                "a view behind a scalar select-list subquery must be reported");
        Assertions.assertTrue(SPMPlanTreeSupport.referencesView(viewCtx,
                parse("SELECT t.a FROM cat.db.t AS t WHERE t.a >"
                        + " (SELECT max(v.a) FROM cat.db.v AS v) + 1")),
                "a view behind a subquery nested in an expression (coercion) must be reported");

        Assertions.assertFalse(SPMPlanTreeSupport.referencesView(ctxResolving(Set.of()),
                parse("SELECT t.a FROM cat.db.t AS t WHERE t.a IN (SELECT u.a FROM cat.db.u AS u)")),
                "a subquery over base tables is not a view reference");
    }

    /** A mocked ConnectContext whose relation resolution reports the given names as views. */
    private static ConnectContext ctxResolving(Set<String> viewNames) {
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        StatementContext statementContext = Mockito.mock(StatementContext.class);
        Mockito.when(ctx.getStatementContext()).thenReturn(statementContext);
        Mockito.when(statementContext.resolveTableWithoutCache(Mockito.anyList(),
                Mockito.any())).thenAnswer(invocation -> {
                    List<String> qualifier = invocation.getArgument(0);
                    String name = qualifier.get(qualifier.size() - 1);
                    return viewNames.contains(name)
                            ? Mockito.mock(View.class) : Mockito.mock(TableIf.class);
                });
        return ctx;
    }

    // ==================== mixed IN / ASOF / conjunct order / sink ====================

    /** Parameterizes a parsed tree with the SPM placeholder builder. */
    private static LogicalPlan param(String sql) {
        LogicalPlan plan = parse(sql);
        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        builder.startNewTree(plan);
        return SPMPlanTreeSupport.transform(plan, builder);
    }

    /**
     * The two filter conjunct SETS are unordered, and the bind side renders placeholders
     * while the user side carries the concrete literal text: a lexical (toSql) sort can
     * pair the wrong expressions when the literal ordering reverses the structural order,
     * rejecting a VALID baseline. The multiset match must accept the reversal.
     */
    @Test
    public void testConjunctLiteralOrderReversalMatches() {
        LogicalPlan bind = param("SELECT * FROM t1 WHERE a > 5 AND b < 10");
        LogicalPlan user = parse("SELECT * FROM t1 WHERE b < 20 AND a > 6");
        Map<Long, Expression> values = new HashMap<>();
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, user, values),
                "a literal-order reversal must not reject the baseline");
        Assertions.assertEquals(2, values.size(), "both literals are extracted: " + values);

        LogicalPlan differentSlot = parse("SELECT * FROM t1 WHERE b < 20 AND c > 6");
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, differentSlot, new HashMap<>()),
                "a conjunct on a different slot must not match");
    }

    /**
     * ASOF ... MATCH_CONDITION(...) USING(k) stores the temporal boundary in a field that
     * is exposed through getExpressions(): the transform must parameterize it and
     * the match must compare it, otherwise a user variant keeps the captured boundary.
     */
    @Test
    public void testAsofMatchConditionTakesPartInTheMatch() {
        LogicalPlan bind = param(
                "SELECT * FROM t1 ASOF JOIN t2 MATCH_CONDITION(t1.ts >= 5) USING(k)");
        LogicalUsingJoin<?, ?> parameterized = findUsingJoin(bind);
        Assertions.assertNotNull(parameterized,
                "ASOF ... USING(k) must parse to a using join");
        Assertions.assertTrue(parameterized.getMatchCondition().isPresent(),
                "the ASOF boundary must be present");
        Assertions.assertEquals(1, parameterized.getUsingSlots().size());
        Assertions.assertEquals(2, parameterized.getExpressions().size());
        Assertions.assertEquals(parameterized.getUsingSlots().get(0), parameterized.getExpressions().get(0));
        Assertions.assertEquals(parameterized.getMatchCondition().get(), parameterized.getExpressions().get(1));
        Assertions.assertTrue(SPMPlanTreeSupport.containsPlaceholder(
                        parameterized.getMatchCondition().get()),
                "the boundary literal must be parameterized: " + parameterized.getMatchCondition());

        Map<Long, Expression> values = new HashMap<>();
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind,
                        parse("SELECT * FROM t1 ASOF JOIN t2 MATCH_CONDITION(t1.ts >= 9) USING(k)"),
                        values),
                "a different boundary VALUE must match (the value is substituted)");
        Assertions.assertFalse(values.isEmpty(), "the boundary value must be extracted");

        Assertions.assertFalse(SPMPlanTreeSupport.check(bind,
                        parse("SELECT * FROM t1 ASOF JOIN t2 MATCH_CONDITION(t1.other >= 9) USING(k)"),
                        new HashMap<>()),
                "a boundary on a different slot must NOT match: replay would keep the captured one");
    }

    /** A SELECT ... INTO OUTFILE statement must be detected as sink-bearing. */
    @Test
    public void testFileSinkStatementsAreRejected() {
        Assertions.assertTrue(SPMPlanTreeSupport.containsFileSink(parse(
                        "SELECT a FROM t1 INTO OUTFILE 'file:///tmp/spm_sink.out' FORMAT AS csv")),
                "an INTO OUTFILE statement must be detected: its destination is not comparable");
        Assertions.assertFalse(SPMPlanTreeSupport.containsFileSink(parse("SELECT a FROM t1")),
                "a plain SELECT is not sink-bearing");
    }

    /**
     * A derived (nameFromChild) alias must STAY derived when a child is rewritten, and the
     * match must require alias-kind parity: otherwise a derived side could pair with an
     * explicitly named side and replay the captured result header. The derived LABEL
     * itself is not part of the match any more - the replay hands the caller's label back
     * (alignRootOutputLabels), so a value variant keeps matching.
     */
    @Test
    public void testDerivedAliasProvenanceSurvivesAndIsEnforced() {
        LogicalPlan bind = param("SELECT k + 1 FROM t1");
        UnboundAlias alias = findUnboundAlias(bind);
        Assertions.assertNotNull(alias, "the select item must carry an alias node");
        Assertions.assertTrue(alias.isNameFromChild(),
                "the transform must preserve nameFromChild");

        LogicalPlan user = parse("SELECT k + 2 FROM t1");
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, user, new HashMap<>()),
                "a derived label carrying the varying literal must keep matching: the replay"
                        + " replaces the frozen alias with the caller's own text");
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse("SELECT k + 1 FROM t1"),
                        new HashMap<>()),
                "the identical derived label still matches");

        LogicalPlan explicitBind = SPMPlanTreeSupport.transform(bind, expr ->
                expr instanceof UnboundAlias
                        ? new UnboundAlias(((UnboundAlias) expr).child(), "total") : expr);
        Assertions.assertFalse(SPMPlanTreeSupport.check(explicitBind, user, new HashMap<>()),
                "explicit vs derived alias must not match");
        Assertions.assertTrue(SPMPlanTreeSupport.check(explicitBind,
                        parse("SELECT k + 2 AS total FROM t1"), new HashMap<>()),
                "the same explicit alias still matches");
    }

    @Test
    public void testDerivedLabelConsumedThroughWildcardProjection() {
        String query = "SELECT s.* FROM (SELECT id, k + 1 FROM t INDEX t) s"
                + " JOIN u ON s.id = u.id ORDER BY `k + 1` LIMIT 1";
        String variant = query.replace("id, k + 1", "id, k + 2");
        Assertions.assertTrue(SPMPlanTreeSupport.check(param(query), parse(query), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(param(query), parse(variant), new HashMap<>()),
                "the same ORDER BY name can bind to a different input when the star's label changes");

        String qualified = query.replace("ORDER BY `k + 1`", "ORDER BY u.`k + 1`");
        Assertions.assertTrue(SPMPlanTreeSupport.check(param(qualified),
                parse(qualified.replace("id, k + 1", "id, k + 2")), new HashMap<>()),
                "an explicitly qualified base column is unaffected");

        String nested = "SELECT d.* FROM (SELECT s.* FROM (SELECT id, k + 1 FROM t) s) d"
                + " JOIN u ON d.id = u.id ORDER BY `k + 1` LIMIT 1";
        Assertions.assertTrue(SPMPlanTreeSupport.check(param(nested), parse(nested), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(param(nested),
                parse(nested.replace("id, k + 1", "id, k + 2")), new HashMap<>()),
                "the dependency survives multiple wildcard boundaries");
    }

    @Test
    public void testSortConsumesLabelBelowOrdinaryProjection() {
        String bind = "SELECT s.id FROM (SELECT id, k + 1 FROM t INDEX t) s ORDER BY s.`k + 1`";
        Assertions.assertTrue(SPMPlanTreeSupport.check(param(bind), parse(bind), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(param(bind),
                parse(bind.replace("id, k + 1", "id, k + 2")), new HashMap<>()));
        String independent = bind.replace("s.`k + 1`", "s.id");
        Assertions.assertTrue(SPMPlanTreeSupport.check(param(independent),
                parse(independent.replace("id, k + 1", "id, k + 2")), new HashMap<>()));
    }

    @Test
    public void testQualifyAndHavingConsumeLabelsBelowProjection() throws Exception {
        String relation = " FROM (SELECT id, k + 1 FROM t INDEX t) s";
        String qualify = "SELECT s.id AS `k + 1`, ROW_NUMBER() OVER (ORDER BY s.id) AS rn"
                + relation + " QUALIFY `k + 1` > 2 AND rn > 0";
        String having = "SELECT s.id" + relation + " HAVING `k + 1` > 2";
        for (String bind : List.of(qualify, having)) {
            Assertions.assertTrue(matchesParameterized(bind, bind), bind);
            Assertions.assertFalse(matchesParameterized(bind, bind.replace("id, k + 1", "id, k + 2")), bind);
        }
        String qualifyIndependent = qualify.replace("QUALIFY `k + 1` > 2 AND", "QUALIFY s.id > 2 AND");
        String havingIndependent = having.replace("HAVING `k + 1`", "HAVING s.id");
        for (String bind : List.of(qualifyIndependent, havingIndependent)) {
            Assertions.assertTrue(matchesParameterized(bind, bind.replace("id, k + 1", "id, k + 2")), bind);
        }
    }

    @Test
    public void testGroupingConsumesOwnDerivedOutputLabel() throws Exception {
        for (String groupBy : List.of("GROUP BY `k + 1`", "GROUP BY GROUPING SETS ((`k + 1`),())")) {
            String bind = "SELECT n FROM (SELECT k + 1, COUNT(*) AS n FROM t INDEX t " + groupBy + ") s";
            String variant = bind.replace("SELECT k + 1,", "SELECT k + 2,");
            Assertions.assertTrue(matchesParameterized(bind, bind), bind);
            Assertions.assertFalse(matchesParameterized(bind, variant), variant);

            String stable = bind.replace("SELECT k + 1,", "SELECT k + 1 AS x,").replace("`k + 1`", "x");
            Assertions.assertTrue(matchesParameterized(stable, stable.replace("SELECT k + 1 AS x",
                    "SELECT k + 2 AS x")), stable);
            String inputKey = bind.replace("`k + 1`", "k");
            Assertions.assertTrue(matchesParameterized(inputKey,
                    inputKey.replace("SELECT k + 1,", "SELECT k + 2,")), inputKey);
        }
    }

    @Test
    public void testNestedFieldConsumesDerivedOutputLabel() throws Exception {
        for (String reference : List.of("s.`struct(k + 1)`.col1", "`struct(k + 1)`.col1")) {
            String bind = "SELECT s.id FROM (SELECT id, struct(k + 1) FROM t INDEX t) s WHERE "
                    + reference + " > 2";
            Assertions.assertTrue(matchesParameterized(bind, bind), bind);
            Assertions.assertFalse(matchesParameterized(bind, bind.replace("id, struct(k + 1)",
                    "id, struct(k + 2)")), bind);
            String stable = bind.replace("id, struct(k + 1)", "id, struct(k + 1) AS x")
                    .replace("`struct(k + 1)`", "x");
            Assertions.assertTrue(matchesParameterized(stable, stable.replace("id, struct(k + 1)",
                    "id, struct(k + 2)")), stable);
        }
    }

    @Test
    public void testRawStarCannotExposeCapturedDerivedLabel() {
        String bind = "SELECT s.* FROM (SELECT id, k + 1 FROM t INDEX t) s";
        String caller = bind.replace("k + 1", "k + 2");
        Assertions.assertThrows(SPMPlanTreeSupport.UnalignableOutputLabelsException.class,
                () -> SPMPlanTreeSupport.alignRootOutputLabels(parse(bind), parse(caller)));
        Assertions.assertDoesNotThrow(() -> SPMPlanTreeSupport.alignRootOutputLabels(parse(bind), parse(bind)));
        String stable = bind.replace("k + 1", "k + 1 AS v");
        Assertions.assertDoesNotThrow(() -> SPMPlanTreeSupport.alignRootOutputLabels(
                parse(stable), parse(stable.replace("k + 1", "k + 2"))));
        String openTail = "SELECT * FROM u CROSS JOIN (SELECT id, k + 1 FROM t INDEX t) s";
        Assertions.assertThrows(SPMPlanTreeSupport.UnalignableOutputLabelsException.class,
                () -> SPMPlanTreeSupport.alignRootOutputLabels(
                        parse(openTail), parse(openTail.replace("k + 1", "k + 2"))));
    }

    @Test
    public void testConsumedCteDerivedLabelIsPartOfMatch() {
        String query = "WITH c AS (SELECT k + 1 FROM t INDEX t) SELECT c.`k + 1` FROM c";
        Assertions.assertTrue(SPMPlanTreeSupport.check(param(query), parse(query), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(param(query),
                parse(query.replace("SELECT k + 1", "SELECT k + 2")), new HashMap<>()));

        String forwarded = "WITH c AS (SELECT k + 1 FROM t), d AS (SELECT * FROM c)"
                + " SELECT x.`k + 1` FROM d x";
        Assertions.assertTrue(SPMPlanTreeSupport.check(param(forwarded), parse(forwarded), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(param(forwarded),
                parse(forwarded.replace("SELECT k + 1", "SELECT k + 2")), new HashMap<>()));

        String declared = "WITH c(v) AS (SELECT k + 1 FROM t) SELECT c.v FROM c";
        Assertions.assertTrue(SPMPlanTreeSupport.check(param(declared),
                parse(declared.replace("k + 1", "k + 2")), new HashMap<>()));
        String display = "WITH c AS (SELECT k + 1 FROM t) SELECT * FROM c";
        Assertions.assertTrue(SPMPlanTreeSupport.check(param(display),
                parse(display.replace("k + 1", "k + 2")), new HashMap<>()));
    }

    @Test
    public void testConsumedCteStarModifierLabelIsPartOfMatch() {
        for (String modifier : List.of("EXCEPT (`k + 1`)", "REPLACE (0 AS `k + 1`)")) {
            String query = "WITH c AS (SELECT id, k + 1 FROM t INDEX t)"
                    + " SELECT d.id FROM (SELECT * " + modifier + " FROM c) d";
            Assertions.assertTrue(SPMPlanTreeSupport.check(param(query), parse(query), new HashMap<>()));
            Assertions.assertFalse(SPMPlanTreeSupport.check(param(query),
                    parse(query.replace("id, k + 1", "id, k + 2")), new HashMap<>()));
        }
    }

    @Test
    public void testCorrelatedSubqueryConsumesDerivedLabel() {
        String query = "SELECT d.id FROM (SELECT id, k + 1 FROM t INDEX t) d"
                + " WHERE EXISTS (SELECT 1 FROM u WHERE u.k = d.`k + 1`)";
        Assertions.assertTrue(SPMPlanTreeSupport.check(param(query), parse(query), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(param(query),
                parse(query.replace("id, k + 1", "id, k + 2")), new HashMap<>()));
    }

    /**
     * TableScanParams has no value-based equals / toString and every parse builds a fresh
     * instance: a baseline using @branch / @options syntax could never hit unless the type
     * and payloads are compared explicitly.
     */
    @Test
    public void testTableScanParamsCompareByValue() {
        Assertions.assertTrue(SPMPlanTreeSupport.check(
                        parse("SELECT * FROM t1 @incr(branch = 'main')"),
                        parse("SELECT * FROM t1 @incr(branch = 'main')"), new HashMap<>()),
                "identical scan parameters must hit");
        Assertions.assertFalse(SPMPlanTreeSupport.check(
                        parse("SELECT * FROM t1 @incr(branch = 'main')"),
                        parse("SELECT * FROM t1 @incr(branch = 'dev')"), new HashMap<>()),
                "differing scan parameters must not match");
        Assertions.assertTrue(SPMPlanTreeSupport.check(
                        parse("SELECT * FROM t1 @options('k' = 'v')"),
                        parse("SELECT * FROM t1 @options('k' = 'v')"), new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(
                        parse("SELECT * FROM t1 @options('k' = 'v')"),
                        parse("SELECT * FROM t1 @options('k' = 'w')"), new HashMap<>()));
        Assertions.assertTrue(SPMPlanTreeSupport.check(
                        parse("SELECT * FROM t1 @snapshot(a, b)"),
                        parse("SELECT * FROM t1 @snapshot(a, b)"), new HashMap<>()),
                "the identifier-list form compares by value too");
    }

    /**
     * The MATCH analyzer decides how the pattern is tokenized and lives outside children():
     * different analyzers must neither share a digest nor match each other.
     */
    @Test
    public void testMatchAnalyzerIsPartOfIdentity() {
        MatchPhrase standard = new MatchPhrase(
                new SlotReference("k", VarcharType.SYSTEM_DEFAULT), new StringLiteral("abc"), "standard");
        MatchPhrase other = new MatchPhrase(
                new SlotReference("k", VarcharType.SYSTEM_DEFAULT), new StringLiteral("abc"), "other");
        Assertions.assertNotEquals(standard.toDigest(), other.toDigest(),
                "the analyzer must take part in the digest");

        LogicalPlan bind = parse(
                "SELECT * FROM t1 WHERE k MATCH_PHRASE 'abc' USING ANALYZER standard");
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(
                        "SELECT * FROM t1 WHERE k MATCH_PHRASE 'abc' USING ANALYZER standard"),
                        new HashMap<>()),
                "identical analyzers must match");
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parse(
                        "SELECT * FROM t1 WHERE k MATCH_PHRASE 'abc' USING ANALYZER english"),
                        new HashMap<>()),
                "a different analyzer must NOT match: replay would keep the captured one");
    }

    /** First LogicalUsingJoin reachable from the plan (null when there is none). */
    private static LogicalUsingJoin<?, ?> findUsingJoin(LogicalPlan plan) {
        final LogicalUsingJoin<?, ?>[] found = new LogicalUsingJoin[1];
        SPMPlanTreeSupport.<RuntimeException>walkPlans(plan, (Plan node) -> {
            if (found[0] == null && node instanceof LogicalUsingJoin) {
                found[0] = (LogicalUsingJoin<?, ?>) node;
            }
        });
        return found[0];
    }

    /** First UnboundAlias reachable through the plan's expressions (null when none). */
    private static UnboundAlias findUnboundAlias(LogicalPlan plan) {
        final UnboundAlias[] found = new UnboundAlias[1];
        SPMPlanTreeSupport.<RuntimeException>walkPlans(plan, (Plan node) -> {
            for (Expression expression : node.getExpressions()) {
                findUnboundAlias(expression, found);
            }
        });
        return found[0];
    }

    private static void findUnboundAlias(Expression expression, UnboundAlias[] found) {
        if (found[0] != null) {
            return;
        }
        if (expression instanceof UnboundAlias) {
            found[0] = (UnboundAlias) expression;
            return;
        }
        for (Expression child : expression.children()) {
            findUnboundAlias(child, found);
        }
    }

    /** Nested placeholder ids are reproducible when rebuilding BIND from stored SQL.
     */
    @Test
    public void testReloadKeepsNestedLiteralIdsAlignedAcrossTexts() {
        String bindSql = "SELECT a FROM t1 WHERE a = 100"
                + " AND EXISTS (SELECT 1 FROM t2 WHERE b = 5)";
        String planSql = "select a from t1 where a = 100"
                + " and exists (select 1 from t2 where b = 5)";
        Assertions.assertNotEquals(bindSql, planSql, "the texts must stay distinct");
        Set<Long> bindIds = placeholderIds(SPMPlanner.rebuildParameterizedBindPlan(
                bindSql, SqlModeHelper.MODE_DEFAULT));
        Set<Long> planIds = placeholderIds(SPMPlanner.rebuildParameterizedBindPlan(
                planSql, SqlModeHelper.MODE_DEFAULT));
        Assertions.assertEquals(2, bindIds.size(),
                "a=100 and b=5 are independent markers; the EXISTS projection stays literal: " + bindIds);
        Assertions.assertEquals(bindIds, planIds,
                "equivalent texts must assign the same placeholder ids");
    }

    /** All placeholder ids of a plan, descending into expression-owned subquery plans. */
    private static Set<Long> placeholderIds(LogicalPlan plan) {
        Set<Long> ids = new HashSet<>();
        SPMPlanTreeSupport.<RuntimeException>walkPlans(plan, (Plan node) -> {
            for (Expression expr : node.getExpressions()) {
                collectPlaceholderIds(expr, ids);
            }
        });
        return ids;
    }

    private static void collectPlaceholderIds(Expression expr, Set<Long> ids) {
        if (expr instanceof SpmConstVar) {
            ids.add(((SpmConstVar) expr).getId());
        } else if (expr instanceof SpmConstList) {
            ids.add(((SpmConstList) expr).getId());
        }
        if (expr instanceof SubqueryExpr) {
            ids.addAll(placeholderIds(((SubqueryExpr) expr).getQueryPlan()));
        }
        for (Expression child : expr.children()) {
            collectPlaceholderIds(child, ids);
        }
    }

    // ==================== dotted identifier boundaries in slot matching ====================

    /**
     * `a.b` (ONE component containing a dot) and a.b (qualifier a + column b) name
     * different columns; the earlier dot-join kept neither the digest nor the AST check
     * boundary, so a user query selecting b could accept a baseline captured for `a.b`
     * and replay its captured value.
     */
    @Test
    public void testDottedSlotBoundariesArePreserved() {
        UnboundSlot dotted = new UnboundSlot(List.of("a.b"));
        UnboundSlot qualified = new UnboundSlot(List.of("a", "b"));
        Assertions.assertEquals("`a.b`", dotted.toDigest(),
                "a component containing a dot must stay delimited in the digest");
        Assertions.assertEquals("a.b", qualified.toDigest(),
                "qualifier + column keeps the plain dotted rendering");
        Assertions.assertNotEquals(dotted.toDigest(), qualified.toDigest());

        // the AST check must reject the pair even though both texts print a.b
        Expression bind = new EqualTo(new SpmConstVar(1L, new IntegerLiteral(1)), dotted);
        Expression user = new EqualTo(new IntegerLiteral(1), qualified);
        Assertions.assertFalse(new SPMAstCheckVisitor().checkExpression(bind, user,
                new HashMap<Long, Expression>()),
                "`a.b` must not match a.b: replay could return the captured column");
        // control: the same reference still matches and extracts
        Map<Long, Expression> values = new HashMap<>();
        Assertions.assertTrue(new SPMAstCheckVisitor().checkExpression(bind,
                new EqualTo(new IntegerLiteral(1), dotted), values));
        Assertions.assertEquals(1, values.size());
    }

    @Test
    public void testConcreteTimestampRequiresSameFractionAndType() {
        NereidsParser parser = new NereidsParser();
        Expression captured = parser.parseExpression("TIMESTAMP '2020-01-01 00:00:00.1'");
        SPMAstCheckVisitor matcher = new SPMAstCheckVisitor();
        Assertions.assertTrue(matcher.checkExpression(captured,
                parser.parseExpression("TIMESTAMP '2020-01-01 00:00:00.1'"), new HashMap<>()));
        Assertions.assertFalse(matcher.checkExpression(captured,
                parser.parseExpression("TIMESTAMP '2020-01-01 00:00:00.2'"), new HashMap<>()));
        Assertions.assertFalse(matcher.checkExpression(captured,
                new DateTimeV2Literal(DateTimeV2Type.of(2), "2020-01-01 00:00:00.10"), new HashMap<>()));
    }

    // ==================== function identity fields outside children() ====================

    /**
     * A function's NAME and DISTINCT flag live OUTSIDE children(), so the generic
     * structural comparison (class + child list) cannot see them: abs(k) and sqrt(k)
     * look like the same node. The visitor must reject such a pair itself instead of
     * relying on the L1/L2 digest pre-filter - the digest upper-cases the name and
     * carries the distinct flag today, but Level 3 is the documented authoritative
     * check and must stay fail-closed if the two mechanisms ever drift apart
     * (replaying an abs() baseline for a sqrt() query evaluates the wrong function).
     */
    @Test
    public void testFunctionIdentityFieldsAreCompared() {
        SlotReference k = new SlotReference("k", IntegerType.INSTANCE);
        Expression bind = new UnboundFunction("abs", List.of(k));

        // control: the same function still matches
        Assertions.assertTrue(new SPMAstCheckVisitor().checkExpression(bind,
                new UnboundFunction("abs", List.of(k)), new HashMap<>()));

        // a different NAME must never match
        Assertions.assertFalse(new SPMAstCheckVisitor().checkExpression(bind,
                new UnboundFunction("sqrt", List.of(k)), new HashMap<>()),
                "abs(k) must not match sqrt(k): the replay would evaluate abs()");

        // the digest upper-cases function names: a case-only difference is the SAME
        // function and must stay matchable
        Assertions.assertTrue(new SPMAstCheckVisitor().checkExpression(bind,
                new UnboundFunction("ABS", List.of(k)), new HashMap<>()),
                "function names compare case-insensitively");

        // the DISTINCT flag is outside children() as well
        Assertions.assertFalse(new SPMAstCheckVisitor().checkExpression(
                new UnboundFunction("count", List.of(k)),
                new UnboundFunction("count", true, List.of(k)), new HashMap<>()),
                "count(k) must not match count(distinct k)");

        // the database qualifier keeps its exact comparison
        Assertions.assertFalse(new SPMAstCheckVisitor().checkExpression(
                new UnboundFunction("db1", "f", List.of(k)),
                new UnboundFunction("db2", "f", List.of(k)), new HashMap<>()),
                "db1.f must not match db2.f");
    }
}
