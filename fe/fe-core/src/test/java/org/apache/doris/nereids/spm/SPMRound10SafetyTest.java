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

import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.spm.manager.BaselineManagerTestAccess;
import org.apache.doris.nereids.spm.matcher.SPMFrozenTreeReplacer;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.statistics.repository.ResultRow;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Provenance / parser-mode / placeholder-forgery tests.
 *
 * Covered here:
 *  - a QUALIFIED user UDF call shaped like the internal placeholder marker
 *    (db._spm_const_var(1)) is never classified as (or replaced like) a frozen
 *    placeholder, for both marker names. Frozen SQL uses the decompiler parser mode.
 *  - the state-sensitive capture exclusions cover SPLIT_LIMIT (execution-only
 *    two-phase LIMIT) and PUSH_DOWN_AGG_THROUGH_JOIN_ON_PKFK (mutable PK/FK constraint).
 */
public class SPMRound10SafetyTest {

    private static LogicalPlan parse(String sql) {
        return (LogicalPlan) new NereidsParser().parseSingle(sql);
    }

    private static LogicalPlan transform(LogicalPlan plan, Map<Long, Expression> values) {
        return SPMPlanTreeSupport.transform(plan,
                expr -> expr.accept(new SPMFrozenTreeReplacer(), values));
    }

    // ==================== #10: qualified marker-like calls are real UDFs ====================

    @Test
    public void testQualifiedPlaceholderCallIsNotFrozen() {
        UnboundFunction unqualified = new UnboundFunction(
                SPMFrozenTreeReplacer.CONST_VAR_FUNC, List.of(new IntegerLiteral(1)));
        UnboundFunction qualified = new UnboundFunction("mydb",
                SPMFrozenTreeReplacer.CONST_VAR_FUNC, List.of(new IntegerLiteral(1)));
        Assertions.assertTrue(SPMFrozenTreeReplacer.isUnsubstitutedPlaceholder(unqualified),
                "the unqualified marker call is SPM's own placeholder");
        Assertions.assertFalse(SPMFrozenTreeReplacer.isUnsubstitutedPlaceholder(qualified),
                "a QUALIFIED call of the same name is a real user UDF reference");
        // both marker names must be namespace-checked
        Assertions.assertFalse(SPMFrozenTreeReplacer.isUnsubstitutedPlaceholder(
                new UnboundFunction("mydb", SPMFrozenTreeReplacer.CONST_LIST_FUNC,
                        List.of(new IntegerLiteral(1)))));

        // parsed trees: the classifier must not forge a frozen tree out of the real call
        Assertions.assertTrue(SPMPlanTreeSupport.containsFrozenPlaceholder(parse(
                "SELECT _spm_const_var(1) AS v FROM t1")));
        Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(parse(
                "SELECT mydb._spm_const_var(1) AS v FROM t1")),
                "db._spm_const_var(1) is an ordinary UDF call, not a placeholder");

        // and the replacer must leave the qualified call untouched while substituting the
        // unqualified one
        LogicalPlan replaced = transform(parse("SELECT _spm_const_var(1) AS v FROM t1"),
                Map.of(1L, new IntegerLiteral(42)));
        Assertions.assertTrue(replaced.treeString().contains("42"),
                "the unqualified placeholder must be substituted: " + replaced.treeString());
        LogicalPlan kept = transform(parse("SELECT mydb._spm_const_var(1) AS v FROM t1"),
                Map.of(1L, new IntegerLiteral(42)));
        Assertions.assertFalse(kept.treeString().contains("42"),
                "the qualified UDF call must never be replaced by the user's literal: "
                        + kept.treeString());
    }

    @Test
    public void testInMemoryBuildCapturesModeBeforeParse() throws Exception {
        BaselinePlan[] holder = new BaselinePlan[1];
        SqlModeHelper.withSqlMode(SqlModeHelper.MODE_PIPES_AS_CONCAT, () -> {
            try {
                holder[0] = SpmPlannerTestAccess.buildBaseline(new SPMPlanner(), "SELECT a || b FROM t1",
                        "SELECT a || b FROM t1");
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            return null;
        });
        BaselinePlan baseline = holder[0];
        Assertions.assertEquals(SqlModeHelper.MODE_PIPES_AS_CONCAT, baseline.getCreatorSqlMode(),
                "the creator mode must describe the parse that produced the bind tree");
        Assertions.assertEquals("", baseline.getSchemaFingerprint(),
                "without a statement context no schema identity can be bound");
    }

    // ==================== #5: legacy temporary-table rows fail closed ====================

    @Test
    public void testLegacyTemporaryTableRowIsRejectedOnLoad() {
        // the frozen text of a legacy GLOBAL temp-table baseline carries the creator
        // session's internal name
        ResultRow tempRow = row("select k from db.t_#TEMP#_x", "select k from db.t_#TEMP#_x");
        RuntimeException error = Assertions.assertThrows(RuntimeException.class,
                () -> BaselineManagerTestAccess.parsePersistedRow(tempRow));
        Assertions.assertTrue(error.getMessage().contains("temporary table"), error.getMessage());

        // the same row without the marker loads normally (control)
        ResultRow plainRow = row("select k from db.t", "select k from db.t");
        Assertions.assertDoesNotThrow(() -> BaselineManagerTestAccess.parsePersistedRow(plainRow));
    }

    /** One spm_baselines row in the SELECT_ALL_SQL column order (16 columns). */
    private static ResultRow row(String bindSql, String planSql) {
        List<String> values = new ArrayList<>();
        values.add("1");                                  // 0 id
        values.add(bindSql);                              // 1 bind_sql
        values.add("digest");                             // 2 bind_sql_digest
        values.add("7");                                  // 3 bind_sql_hash
        values.add(planSql);                              // 4 plan_sql
        values.add("qid");                                // 5 query_id
        values.add("0.0");                                // 6 cost
        values.add("-1");                                 // 7 query_time_ms
        values.add("USER");                               // 8 source
        values.add("ENABLED");                            // 9 status
        // 10/11 create_time / update_time: the TIMESTAMPTZ columns are read as the MICROSECOND
        // difference from the epoch (see BaselineManager#storedMicros), i.e. the epoch-microsecond
        // INTEGER the model keeps
        values.add("1767225600000000");
        values.add("1767225600000000");
        values.add(String.valueOf(SqlModeHelper.MODE_DEFAULT)); // 12 sql_mode
        values.add("");                                   // 13 schema_fingerprint
        values.add("digest");                             // 14 plan_sql_digest
        return new ResultRow(values);
    }

    // ==================== #6 / #8: capture excludes the two state-sensitive rules ===

    @Test
    public void testExcludedRulesCoverSplitLimitAndPkFkAggPushDown() {
        Assertions.assertTrue(SPMOptimizer.CAPTURE_EXCLUSIONS.contains(RuleType.SPLIT_LIMIT),
                "the two-phase LIMIT split must be excluded from frozen-plan creation");
        Assertions.assertTrue(SPMOptimizer.CAPTURE_EXCLUSIONS
                .contains(RuleType.PUSH_DOWN_AGG_THROUGH_JOIN_ON_PKFK),
                "the PK/FK aggregate push down must be excluded (mutable constraint state)");
        // and both names must stay parseable by the capture mask builder (RuleType.valueOf)
        Assertions.assertEquals(RuleType.SPLIT_LIMIT, RuleType.valueOf("SPLIT_LIMIT"));
        Assertions.assertEquals(RuleType.PUSH_DOWN_AGG_THROUGH_JOIN_ON_PKFK,
                RuleType.valueOf("PUSH_DOWN_AGG_THROUGH_JOIN_ON_PKFK"));
    }

    /**
     * Rules whose rewrite is justified by DataTrait uniqueness - which may come from a
     * DECLARED UNIQUE constraint that the schema fingerprint does not capture (only
     * table id + base columns are hashed) - must stay excluded during capture: dropping
     * the declaration after freezing would leave the rewrite in place and produce wrong
     * results (Window(SUM(v) PARTITION BY k) frozen as Project(v) -> Scan(t) returns
     * 10,20 instead of 30,30 once the declaration is gone).
     */
    @Test
    public void testUniquenessDependentRulesAreExcluded() {
        // Only capture can simplify ranks proven unique by a grouping key.
        int window = RuleType.SIMPLIFY_WINDOW_EXPRESSION.type();
        Assertions.assertFalse(SPMOptimizer.buildSpmExcludedRuleMask().get(window));
        for (String name : List.of("AGG_SCALAR_SUBQUERY_TO_WINDOW_FUNCTION",
                "PUSH_DOWN_TOP_N_DISTINCT_THROUGH_JOIN",
                "PUSH_DOWN_TOP_N_DISTINCT_THROUGH_PROJECT_JOIN")) {
            Assertions.assertTrue(SPMOptimizer.CAPTURE_EXCLUSIONS.contains(RuleType.valueOf(name)),
                    name + " derives its rewrite from a DECLARED UNIQUE constraint (mutable)"
                            + " and must be excluded from frozen-plan creation");
            Assertions.assertEquals(name, RuleType.valueOf(name).name(),
                    "the name must stay parseable by the capture mask builder");
        }
    }

    // ==================== #11: fingerprint needs a session ====================

    @Test
    public void testSchemaFingerprintIsEmptyWithoutContext() {
        Assertions.assertEquals("", SPMPlanTreeSupport.schemaFingerprint(null,
                parse("SELECT * FROM t1 WHERE k = 1")),
                "without a session no table can be resolved: the check must stay disabled");
    }

    // ==================== #6: top-level LIMIT / OFFSET are outside the digest ====================

    @Test
    public void testSpmOffsetDigestPreservesQuotedNames() {
        String sql = "SELECT l.k-r.k FROM `a b OFFSET ?` l CROSS JOIN `a b` r";
        String swapped = "SELECT l.k-r.k FROM `a b` l CROSS JOIN `a b OFFSET ?` r";
        String key = parse(sql).toSpmDigest();
        Assertions.assertTrue(key.contains("`a b OFFSET ?`"));
        Assertions.assertNotEquals(key, parse(swapped).toSpmDigest());
        Assertions.assertEquals(parse(sql + " LIMIT 10").toSpmDigest(),
                parse(sql + " LIMIT 20 OFFSET 5").toSpmDigest());
    }

    @Test
    public void testTopLevelLimitOffsetAreDigestIndependent() {
        LogicalPlan ten = parse("SELECT k FROM t1 ORDER BY k LIMIT 10");
        LogicalPlan twenty = parse("SELECT k FROM t1 ORDER BY k LIMIT 20");
        LogicalPlan twentyOffset = parse("SELECT k FROM t1 ORDER BY k LIMIT 20 OFFSET 5");
        String key = ten.toSpmDigest();
        Assertions.assertEquals(key, twenty.toSpmDigest(),
                "the LIMIT value must not be part of the matching key");
        Assertions.assertNotEquals(ten.toDigest(), twentyOffset.toDigest(),
                "ordinary query digests must still render OFFSET");
        Assertions.assertEquals(key, twentyOffset.toSpmDigest(),
                "SPM digest must be OFFSET-independent without altering identifier text");

        // and the structural match accepts the value mismatch (top-level limits are
        // adopted from the user query), while a subquery limit stays exact
        Assertions.assertTrue(SPMPlanTreeSupport.check(ten, twentyOffset,
                new java.util.HashMap<>()),
                "a top-level LIMIT / OFFSET difference must pass Level 3");
        LogicalPlan subTen = parse(
                "SELECT k FROM t1 WHERE k IN (SELECT k FROM t2 LIMIT 2)");
        LogicalPlan subTwenty = parse(
                "SELECT k FROM t1 WHERE k IN (SELECT k FROM t2 LIMIT 5)");
        Assertions.assertFalse(SPMPlanTreeSupport.check(subTen, subTwenty,
                new java.util.HashMap<>()),
                "a LIMIT inside a subquery plan is not reachable by the positional merge"
                        + " and must stay exact-matched");
    }
}
