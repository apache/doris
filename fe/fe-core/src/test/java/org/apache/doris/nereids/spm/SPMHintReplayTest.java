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

import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.SelectHint;
import org.apache.doris.nereids.properties.SelectHintOrdered;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.VariableMgr;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Set;

class SPMHintReplayTest {
    private ConnectContext context;

    @BeforeEach
    void setUp() {
        context = new ConnectContext();
        context.setSessionVariable(new SessionVariable());
        context.getSessionVariable().setSqlMode(0L);
        context.getSessionVariable().setTimeZone("+00:00");
        context.setStatementContext(new StatementContext(context, null));
        context.setThreadLocalInfo();
    }

    @AfterEach
    void tearDown() {
        ConnectContext.remove();
    }

    private static List<SelectHint> hints(Plan plan) {
        List<SelectHint> result = new ArrayList<>();
        SPMPlanTreeSupport.<RuntimeException>walkPlans(plan, node -> {
            if (node instanceof LogicalSelectHint) {
                result.addAll(((LogicalSelectHint<?>) node).getHints());
            }
        });
        return result;
    }

    @Test
    void alignReplayLabelsThroughPlanOnlyHint() {
        NereidsParser parser = new NereidsParser();
        LogicalPlan caller = parser.parseSingle("SELECT k AS x FROM t INDEX t");
        LogicalPlan replay = parser.parseSingle(
                "SELECT /*+ SET_VAR(time_zone='+08:00') ORDERED */ k AS y FROM t INDEX t");
        LogicalPlan stripped = SPMPlanTreeSupport.stripSetVarHints(replay);
        LogicalPlan aligned = SPMPlanTreeSupport.alignRootOutputLabels(stripped, caller);
        List<SelectHint> retained = hints(aligned);
        Assertions.assertEquals(1, retained.size());
        Assertions.assertInstanceOf(SelectHintOrdered.class, retained.get(0));
        Plan node = aligned;
        while (!(node instanceof LogicalProject)) {
            Assertions.assertEquals(1, node.children().size());
            node = node.child(0);
        }
        UnboundAlias item = (UnboundAlias) ((LogicalProject<?>) node).getProjects().get(0);
        Assertions.assertEquals("x", item.getAlias().orElseThrow());
    }

    @Test
    void nestedSqlModeHintMatchesCreationReloadAndForwarding() throws Exception {
        String sql = "SELECT s.a || s.b AS c FROM"
                + " (SELECT /*+ SET_VAR(sql_mode='PIPES_AS_CONCAT') */ a, b FROM t) s";
        BaselinePlan baseline = SpmPlannerTestAccess.buildBaseline(new SPMPlanner(), sql, sql);
        Assertions.assertEquals(0L, baseline.getCreatorSqlMode());
        VariableMgr.revertSessionValue(context.getSessionVariable());
        context.getSessionVariable().clearSessionOriginValue();
        context.setStatementContext(new StatementContext(context, null));
        LogicalPlan caller = new NereidsParser().parseSingle(sql);
        Assertions.assertTrue(SPMPlanTreeSupport.check(baseline.getParameterizedBindPlan(), caller,
                new HashMap<>()));
        Assertions.assertEquals(baseline.getBindSqlDigest(), SPMPlanner.queryMatchKey(context, sql).first);
        LogicalPlan rebuilt = SPMPlanner.rebuildParameterizedBindPlan(sql, baseline.getCreatorSqlMode());
        Assertions.assertTrue(SPMPlanTreeSupport.check(rebuilt, caller, new HashMap<>()));
        Assertions.assertEquals(SqlModeHelper.MODE_PIPES_AS_CONCAT,
                context.getSessionVariable().getSqlMode(), "stored parsing must leave the live mode untouched");
    }

    @Test
    void replayTakesSetVarFromCallerAndPreservesPlanHints() {
        String bindSql = "SELECT /*+ SET_VAR(time_zone='+00:00') */ from_unixtime(k) AS c FROM t";
        String planSql = "SELECT /*+ SET_VAR(time_zone='+08:00') ORDERED */ from_unixtime(k) AS c FROM t";
        LogicalPlan bind = (LogicalPlan) SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(bindSql, 0L);
        LogicalPlan plan = (LogicalPlan) SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(planSql, 0L);
        LogicalPlan caller = new NereidsParser().parseSingle(bindSql);
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, caller, new HashMap<>()));
        LogicalPlan replay = SPMPlanTreeSupport.attachCallerSetVarHints(
                SPMPlanTreeSupport.stripSetVarHints(plan), caller);
        List<SelectHint> replayHints = hints(replay);
        Assertions.assertEquals(2, replayHints.size());
        Assertions.assertTrue(replayHints.stream().anyMatch(SelectHintOrdered.class::isInstance));
        SelectHintSetVar setVar = (SelectHintSetVar) replayHints.stream()
                .filter(SelectHintSetVar.class::isInstance).findFirst().orElseThrow();
        Assertions.assertEquals("+00:00", setVar.getParameters().get("time_zone").orElseThrow());
        setVar.applyToStatement(context.getStatementContext());
        Assertions.assertEquals("+00:00", context.getSessionVariable().getTimeZone());
    }

    @Test
    void planOnlySetVarCannotReachAnUnhintedCallerThroughAScalarSubquery() {
        String bindSql = "SELECT (SELECT from_unixtime(k) FROM t) AS c";
        String planSql = "SELECT (SELECT /*+ SET_VAR(time_zone='+08:00') ORDERED */"
                + " from_unixtime(k) FROM t) AS c";
        LogicalPlan plan = (LogicalPlan) SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(planSql, 0L);
        Assertions.assertEquals("+00:00", context.getSessionVariable().getTimeZone());
        LogicalPlan caller = new NereidsParser().parseSingle(bindSql);
        LogicalPlan stripped = SPMPlanTreeSupport.stripSetVarHints(plan);
        LogicalPlan replay = SPMPlanTreeSupport.attachCallerSetVarHints(stripped, caller);
        Assertions.assertSame(stripped, replay);
        Assertions.assertEquals(1, hints(replay).size());
        Assertions.assertTrue(hints(replay).get(0) instanceof SelectHintOrdered);
    }

    @Test
    void rebindableAssignmentsAreTransparentToLookupAndRebuiltTrees() {
        checkRebindableHints("ENABLE_DECIMAL256=false,decimal_overflow_scale=6",
                "enable_decimal256=true,decimal_overflow_scale=2");
        checkRebindableHints("TIME_ZONE='+00:00'", "time_zone='+08:00'");
        checkRebindableHints("LC_TIME_NAMES='en_US'", "lc_time_names='fr_FR'");
        checkRebindableHints("BLOCK_ENCRYPTION_MODE='AES_128_ECB'", "block_encryption_mode='AES_256_ECB'");
        checkRebindableHints("MEMO_LOGICAL_ROW_COUNT_AGGREGATION_POLICY='median',"
                        + "arrow_flight_sql_map_as_list=false,serde_dialect='doris'",
                "memo_logical_row_count_aggregation_policy='min',arrow_flight_sql_map_as_list=true,"
                        + "serde_dialect='presto'");
        for (String key : List.of("collation_connection", "collation_database", "collation_server")) {
            checkRebindableHints(key + "='utf8mb4_0900_bin'", key + "='utf8mb4_general_ci'");
        }
        checkRebindableHints("ENABLE_CTE_MATERIALIZE=false,inline_cte_referenced_threshold=7,"
                        + "cte_inline_mode=0,topn_lazy_materialization_threshold=1,enable_nereids_rules=''",
                "enable_cte_materialize=true,inline_cte_referenced_threshold=0,"
                        + "cte_inline_mode=1,topn_lazy_materialization_threshold=2,"
                        + "enable_nereids_rules='BINDING_RELATION'");
    }

    private void checkRebindableHints(String original, String replacement) {
        checkOptionalHints("SET_VAR(" + original + ")", "SET_VAR(" + replacement + ")");
    }

    @Test
    void planHintsAndSetVarAreOptionalInEachQueryBlock() {
        checkOptionalHints("ORDERED", "ORDERED");
        checkOptionalHints("LEADING(a b)", "LEADING(b a)");
        checkRebindableHints("query_timeout=100", "query_timeout=101");
    }

    private void checkOptionalHints(String original, String replacement) {
        for (String template : List.of(
                "SELECT %s SUM(d) AS s FROM t WHERE k>1",
                "WITH a AS (SELECT %s SUM(d) AS s FROM t) SELECT s FROM a",
                "SELECT (SELECT %s SUM(d) FROM t) AS s")) {
            String plain = String.format(template, "");
            String hinted = String.format(template, "/*+ " + original + " */");
            String changed = String.format(template, "/*+ " + replacement + " */");
            String digest = SPMPlanner.canonicalBindDigest(context, plain);
            Assertions.assertFalse(digest.isEmpty());
            for (String bind : List.of(plain, hinted)) {
                LogicalPlan rebuilt = SPMPlanner.rebuildParameterizedBindPlan(bind, 0L);
                Assertions.assertEquals(digest, SPMPlanner.canonicalForwardedCreateIdentities(context, bind, bind)[0]);
                for (String caller : List.of(plain, changed)) {
                    Assertions.assertEquals(digest, SPMPlanner.queryMatchKey(context, caller).first);
                    LogicalPlan parsed = (LogicalPlan) SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(
                            caller, 0L);
                    Assertions.assertTrue(SPMPlanTreeSupport.check(rebuilt, parsed, new HashMap<>()), caller);
                    Assertions.assertEquals(caller.equals(plain) ? 0 : 1, hints(parsed).size());
                }
            }
        }
    }

    @Test
    void mixedHintsDoNotChangeQueryIdentityOrMutateInputs() {
        String optional = ",enable_decimal256=true,enable_cte_materialize=false,"
                + "lc_time_names='de_DE',time_zone='+00:00'";
        String sql = "SELECT /*+ SET_VAR(query_timeout=100" + optional + ") ORDERED */ k FROM t";
        LogicalPlan bind = (LogicalPlan) SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(sql, 0L);
        String stripped = sql.replace(optional, "");
        String withoutOrdered = stripped.replace(" ORDERED", "");
        for (String caller : List.of(stripped, withoutOrdered, stripped.replace("100", "101"),
                withoutOrdered.replace("100", "101"),
                stripped.replace("query_timeout=100", "decimal_overflow_scale=4"))) {
            LogicalPlan plan = (LogicalPlan) SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(caller, 0L);
            Assertions.assertEquals(bind.toSpmDigest(), plan.toSpmDigest(), caller);
            Assertions.assertTrue(SPMPlanTreeSupport.check(bind, plan, new HashMap<>()), caller);
        }
        Assertions.assertEquals(Set.of("time_zone", "enable_decimal256", "enable_cte_materialize",
                        "lc_time_names", "query_timeout"),
                ((SelectHintSetVar) hints(bind).get(0)).getParameters().keySet());
    }

    @Test
    void manualPlanCanOnlyRepeatBindSettingsAcrossBlocks() {
        String query = "SELECT %s k FROM t WHERE k IN (SELECT %s k FROM u)";
        LogicalPlan bind = parseWithoutSettings(String.format(query,
                "/*+ SET_VAR(query_timeout=100,enable_decimal256=true) */", ""));
        for (String setting : List.of("", "/*+ SET_VAR(QUERY_TIMEOUT=100) */",
                "/*+ SET_VAR(enable_decimal256=1,query_timeout=100) */")) {
            Assertions.assertTrue(SPMPlanTreeSupport.manualSettingsMatch(bind,
                    parseWithoutSettings(String.format(query, "", setting))));
        }
        for (String setting : List.of("query_timeout=101", "enable_decimal256=false", "sql_select_limit=1")) {
            Assertions.assertFalse(SPMPlanTreeSupport.manualSettingsMatch(bind, parseWithoutSettings(
                    String.format(query, "", "/*+ SET_VAR(" + setting + ") */"))));
        }
    }

    private LogicalPlan parseWithoutSettings(String sql) {
        return (LogicalPlan) SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(sql, 0L);
    }

    @Test
    void uniformCallerHintsInsideExpressionSubqueriesCanBeFlattened() {
        NereidsParser parser = new NereidsParser();
        for (String sql : List.of(
                "SELECT (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d) FROM t),"
                        + " (SELECT /*+ SET_VAR(ENABLE_DECIMAL256=true) */ SUM(d) FROM t)",
                "SELECT k FROM t WHERE k IN (SELECT /*+ SET_VAR(enable_decimal256=true) */ k FROM t)",
                "WITH s AS (SELECT (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d) FROM t) AS a)"
                        + " SELECT a FROM s",
                "SELECT /*+ SET_VAR(enable_decimal256=true) */ (SELECT SUM(d) FROM t)")) {
            LogicalPlan caller = parser.parseSingle(sql);
            LogicalPlan inlined = parser.parseSingle("SELECT SUM(d) FROM t");
            LogicalSelectHint<?> replay = Assertions.assertInstanceOf(LogicalSelectHint.class,
                    SPMPlanTreeSupport.attachCallerSetVarHints(inlined, caller), sql);
            Assertions.assertFalse(SPMPlanTreeSupport.hasNonUniformSetVarHints(caller), sql);
            Assertions.assertSame(inlined, replay.child(0));
            for (SelectHint hint : replay.getHints()) {
                Assertions.assertEquals("1", ((SelectHintSetVar) hint).getParameters()
                        .values().iterator().next().orElseThrow());
            }
        }
    }

    @Test
    void conflictingOrInterdependentAssignmentsCannotBeFlattened() {
        for (String sql : List.of(
                "SELECT (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d) FROM t),"
                        + " (SELECT /*+ SET_VAR(enable_decimal256=false) */ SUM(d) FROM t)",
                "SELECT /*+ SET_VAR(enable_cte_materialize=true) */ k FROM t WHERE k IN"
                        + " (SELECT /*+ SET_VAR(enable_cte_materialize=false) */ k FROM t)",
                "SELECT /*+ SET_VAR(lc_time_names='en_US') */ k FROM"
                        + " (SELECT /*+ SET_VAR(lc_time_names='fr_FR') */ k FROM t) s",
                "SELECT /*+ SET_VAR(query_timeout=100,QUERY_TIMEOUT=200) */ k FROM t",
                "SELECT /*+ SET_VAR(force_pushdown_zonemap_minmax=true) */ k FROM"
                        + " (SELECT /*+ SET_VAR(enable_pushdown_string_minmax=false) */ k FROM t) s",
                "SELECT /*+ SET_VAR(query_timeout=100) */ k FROM"
                        + " (SELECT /*+ SET_VAR(max_execution_time=200000) */ k FROM t) s")) {
            LogicalPlan caller = (LogicalPlan) SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(sql, 0L);
            Assertions.assertTrue(SPMPlanTreeSupport.hasNonUniformSetVarHints(caller), sql);
            Assertions.assertNull(SPMPlanTreeSupport.attachCallerSetVarHints(
                    SPMPlanTreeSupport.stripSetVarHints(caller), caller), sql);
        }
    }

    @Test
    void callerSetVarIsAttachedWhenTheCapturedPlanHasNone() {
        LogicalPlan caller = new NereidsParser().parseSingle(
                "SELECT /*+ SET_VAR(time_zone='+08:00') */ from_unixtime(k) AS c FROM t");
        LogicalPlan plan = new NereidsParser().parseSingle("SELECT from_unixtime(k) AS c FROM t");
        LogicalPlan replay = SPMPlanTreeSupport.attachCallerSetVarHints(plan, caller);
        Assertions.assertEquals(1, hints(replay).size());
        Assertions.assertEquals("+08:00", ((SelectHintSetVar) hints(replay).get(0))
                .getParameters().get("time_zone").orElseThrow());
    }

    @Test
    void repeatedStatementApplicationRetainsTheOriginalValueForCleanup() throws Exception {
        LogicalPlan caller = new NereidsParser().parseSingle(
                "SELECT /*+ SET_VAR(sql_mode='PIPES_AS_CONCAT') */ k FROM t");
        SelectHintSetVar setVar = (SelectHintSetVar) hints(caller).get(0);
        setVar.applyToStatement(context.getStatementContext());
        setVar.applyToStatement(context.getStatementContext());
        Assertions.assertEquals(SqlModeHelper.MODE_PIPES_AS_CONCAT,
                context.getSessionVariable().getSqlMode());
        Assertions.assertEquals(0L, context.getStatementContext().getSpmOriginSqlMode());
        VariableMgr.revertSessionValue(context.getSessionVariable());
        Assertions.assertEquals(0L, context.getSessionVariable().getSqlMode());
    }

    @Test
    void protectedSettingsStillFollowCallerHintsOnReplay() {
        String sql = "SELECT /*+ SET_VAR(enable_cte_materialize=%s) */ k FROM t";
        LogicalPlan plan = (LogicalPlan) SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(
                String.format(sql, "true"), 0L);
        LogicalPlan caller = (LogicalPlan) SPMPlanTreeSupport.parseStoredSqlWithoutSetVarSideEffects(
                String.format(sql, "false"), 0L);
        Assertions.assertTrue(SPMPlanTreeSupport.check(plan, caller, new HashMap<>()));
        LogicalPlan replay = SPMPlanTreeSupport.attachCallerSetVarHints(
                SPMPlanTreeSupport.stripSetVarHints(plan), caller);
        List<SelectHint> retained = hints(replay);
        Assertions.assertEquals(1, retained.size());
        context.getSessionVariable().enableCTEMaterialize = true;
        ((SelectHintSetVar) retained.get(0)).applyToStatement(context.getStatementContext());
        Assertions.assertFalse(context.getSessionVariable().enableCTEMaterialize);
    }
}
