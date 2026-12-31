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

import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.commands.spm.ShowBaselinePlansCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;

/**
 * Matching / parser safety.
 *
 * - Check query shape independently of plan hints and caller settings.
 * - SHOW BASELINE PLANS LIKE must decode the raw SQL string literal (doubled quotes /
 *   backslash escapes) before PatternMatcher; only stripping the surrounding quotes
 *   handed the matcher the ESCAPED characters, so a pattern containing an apostrophe
 *   could never match the stored SQL.
 */
public class SPMRound12SafetyTest {

    private static LogicalPlan parse(String sql) {
        return (LogicalPlan) new NereidsParser().parseSingle(sql);
    }

    private static boolean matches(String bindSql, String userSql) {
        return SPMPlanTreeSupport.check(parse(bindSql), parse(userSql),
                new HashMap<Long, Expression>());
    }

    // ==================== R12-2: SELECT hints are transparent to structural matching ====================

    @Test
    public void testTimeZoneIsReboundForTheCaller() {
        String plain = "SELECT k FROM spm_r12_t WHERE k = 1";
        String plus = "SELECT /*+ SET_VAR(time_zone='+08:00') */ k FROM spm_r12_t WHERE k = 1";
        String minus = "SELECT /*+ SET_VAR(time_zone='-08:00') */ k FROM spm_r12_t WHERE k = 1";
        Assertions.assertTrue(matches(plus, plus));
        Assertions.assertTrue(matches(plus, minus));
        Assertions.assertTrue(matches(plus, plain));
        Assertions.assertTrue(matches(plain, plus));
        Assertions.assertTrue(matches(plus, minus.replace("time_zone=", "query_timeout=100,time_zone=")));
    }

    @Test
    public void testSqlModeIsCheckedOutsideStructuralMatching() {
        String pipes = "SELECT /*+ SET_VAR(sql_mode='PIPES_AS_CONCAT') */ k FROM spm_r12_t";
        String fullGroupBy = "SELECT /*+ SET_VAR(sql_mode='ONLY_FULL_GROUP_BY') */ k FROM spm_r12_t";
        Assertions.assertTrue(matches(pipes, pipes));
        Assertions.assertTrue(matches(pipes, fullGroupBy));
        Assertions.assertFalse(matches(pipes, fullGroupBy.replace(" k FROM", " v FROM")));
    }

    @Test
    public void testSetVarKeyOrderIsNotSemantic() {
        String first = "SELECT /*+ SET_VAR(batch_size=1024, query_timeout=100) */"
                + " k FROM spm_r12_t WHERE k = 1";
        String reversed = "SELECT /*+ SET_VAR(query_timeout=100, batch_size=1024) */"
                + " k FROM spm_r12_t WHERE k = 1";
        Assertions.assertTrue(matches(first, reversed),
                "the pairs of ONE SET_VAR hint are a map: writing them in another order is"
                        + " the same setting and must not lose the match");
    }

    @Test
    public void testMvHintPolicyIsSeparateFromStructuralMatching() {
        // tryRewritePlan rejects these callers before the structural comparison tested here.
        String one = "SELECT /*+ SET_VAR(time_zone='+08:00') */ k FROM spm_r12_t WHERE k = 1";
        String extra = "SELECT /*+ SET_VAR(time_zone='+08:00') USE_MV(spm_r12_t) */"
                + " k FROM spm_r12_t WHERE k = 1";
        Assertions.assertTrue(matches(one, extra));
        String mvA = "SELECT /*+ USE_MV(spm_r12_t) */ k FROM spm_r12_t WHERE k = 1";
        String mvB = "SELECT /*+ USE_MV(spm_r12_other) */ k FROM spm_r12_t WHERE k = 1";
        Assertions.assertTrue(matches(mvA, mvA));
        Assertions.assertTrue(matches(mvA, mvB));
        Assertions.assertTrue(matches(mvA, mvB.replace("USE_MV", "NO_USE_MV")));
        Assertions.assertNotEquals(parse(mvA).toSpmDigest(),
                parse(mvB.replace("FROM spm_r12_t", "FROM spm_r12_other")).toSpmDigest());
        Assertions.assertFalse(matches(mvA, mvB.replace("WHERE k = 1", "WHERE k > 1")));
    }

    @Test
    public void testNestedBlockSettingsCanChange() {
        String plus = "SELECT s.k FROM (SELECT /*+ SET_VAR(time_zone='+08:00') */ k"
                + " FROM spm_r12_t) s WHERE s.k = 1";
        String minus = "SELECT s.k FROM (SELECT /*+ SET_VAR(time_zone='-08:00') */ k"
                + " FROM spm_r12_t) s WHERE s.k = 1";
        Assertions.assertTrue(matches(plus, plus));
        Assertions.assertTrue(matches(plus, minus));
        Assertions.assertTrue(matches(plus, minus.replace("time_zone=", "query_timeout=100,time_zone=")));
    }

    // ==================== R12-3: SHOW BASELINE PLANS LIKE literal decoding ====================

    @Test
    public void testShowBaselinePlansLikeDecodesSqlLiteral() {
        ShowBaselinePlansCommand apostrophe = (ShowBaselinePlansCommand) parse(
                "SHOW BASELINE PLANS LIKE '%a''b%'");
        Assertions.assertEquals("%a'b%", apostrophe.getPattern(),
                "the doubled quote of the literal must be decoded ONCE: the matcher needs"
                        + " the character the stored SQL contains, not the escape");

        ShowBaselinePlansCommand backslash = (ShowBaselinePlansCommand) parse(
                "SHOW BASELINE PLANS LIKE '%a\\\\b%'");
        Assertions.assertEquals("%a\\b%", backslash.getPattern(),
                "a backslash escape of the literal must be decoded as well");

        ShowBaselinePlansCommand plain = (ShowBaselinePlansCommand) parse(
                "SHOW BASELINE PLANS LIKE '%lineitem%'");
        Assertions.assertEquals("%lineitem%", plain.getPattern(),
                "a pattern without escapes must decode to itself");

        ShowBaselinePlansCommand noPattern = (ShowBaselinePlansCommand) parse(
                "SHOW BASELINE PLANS");
        Assertions.assertNull(noPattern.getPattern(),
                "without a LIKE clause there is no pattern");
    }
}
